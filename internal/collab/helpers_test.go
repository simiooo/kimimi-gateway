package collab

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/reearth/ygo/crdt"
	"github.com/riverqueue/river"
	storepkg "github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.UnixMilli(1_700_000_000_000)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func openStoreAt(t *testing.T, dir string) *storepkg.Store {
	t.Helper()
	ctx := context.Background()
	st, err := storepkg.Open(ctx, storepkg.Config{Driver: "sqlite", DataDir: dir})
	require.NoError(t, err)
	require.NoError(t, storepkg.RunMigrations(ctx, st))
	return st
}

// newTestStore opens a migrated SQLite store in a temp dir and registers close
// cleanup.
func newTestStore(t *testing.T) *storepkg.Store {
	t.Helper()
	st := openStoreAt(t, t.TempDir())
	t.Cleanup(func() {
		_ = st.Close()
	})
	return st
}

// newTestManager builds a RoomManager bound to st with cleanup.
func newTestManager(t *testing.T, st *storepkg.Store, cfg Config) *RoomManager {
	t.Helper()
	mgr, err := NewRoomManager(st, nil, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = mgr.Close()
	})
	return mgr
}

func newTestManagerWithRiver(t *testing.T, st *storepkg.Store, cfg Config, riverClient *river.Client[*sql.Tx]) *RoomManager {
	t.Helper()
	mgr, err := NewRoomManager(st, riverClient, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = mgr.Close()
	})
	return mgr
}

// peerDoc is an independent Y.Doc with all five composer shared types
// pre-created before any ApplyUpdateV1 (ygo/Dart interop rule).
type peerDoc struct {
	doc   *crdt.Doc
	text  *crdt.YText
	order *crdt.YArray
	atts  *crdt.YMap
	cmd   *crdt.YMap
	meta  *crdt.YMap
}

func newPeerDoc(clientID uint64) *peerDoc {
	var opts []crdt.DocOption
	if clientID != 0 {
		opts = append(opts, crdt.WithClientID(crdt.ClientID(clientID)))
	}
	doc := crdt.New(opts...)
	return &peerDoc{
		doc:   doc,
		text:  doc.GetText(SharedKeyText),
		order: doc.GetArray(SharedKeyAttachmentOrder),
		atts:  doc.GetMap(SharedKeyAttachments),
		cmd:   doc.GetMap(SharedKeyCommandState),
		meta:  doc.GetMap(SharedKeyMeta),
	}
}

func (p *peerDoc) Destroy() { p.doc.Destroy() }

func (p *peerDoc) FullState() []byte {
	return crdt.EncodeStateAsUpdateV1(p.doc, crdt.StateVector{})
}

func (p *peerDoc) Text() string    { return p.text.ToString() }
func (p *peerDoc) Order() []string { return anyToStrings(p.order.ToSlice()) }
func (p *peerDoc) MetaGet(k string) (string, bool) {
	return getMapString(p.meta, k)
}

func anyToStrings(vals []any) []string {
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		if s, ok := v.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

type seedSpec struct {
	text         string
	attachments  map[string]string
	order        []string
	commandState map[string]string
	meta         map[string]string
}

func buildSeedUpdate(t *testing.T, spec seedSpec) []byte {
	t.Helper()
	p := newPeerDoc(0)
	defer p.Destroy()
	p.doc.Transact(func(txn *crdt.Transaction) {
		if spec.text != "" {
			p.text.Insert(txn, 0, spec.text, nil)
		}
		for id, js := range spec.attachments {
			p.atts.Set(txn, id, js)
		}
		if len(spec.order) > 0 {
			vals := make([]any, len(spec.order))
			for i, id := range spec.order {
				vals[i] = id
			}
			p.order.Push(txn, vals)
		}
		for k, v := range spec.commandState {
			p.cmd.Set(txn, k, v)
		}
		for k, v := range spec.meta {
			p.meta.Set(txn, k, v)
		}
	}, "seed")
	return p.FullState()
}

func seedRoom(t *testing.T, mgr *RoomManager, roomKey string, spec seedSpec) {
	t.Helper()
	upd := buildSeedUpdate(t, spec)
	require.NoError(t, mgr.ApplySyncUpdate(context.Background(), roomKey, upd, ""))
}

// clientUpdateAppendText builds a full-state client update from an independent
// doc that synced the room's current state and appended suffix to the end.
func clientUpdateAppendText(t *testing.T, mgr *RoomManager, roomKey string, clientID uint64, suffix string) []byte {
	t.Helper()
	var base []byte
	require.NoError(t, mgr.WithRoom(context.Background(), roomKey, func(r *Room) error {
		base = r.FullStateLocked()
		return nil
	}))
	p := newPeerDoc(clientID)
	defer p.Destroy()
	require.NoError(t, crdt.ApplyUpdateV1(p.doc, base, "test-base"))
	p.doc.Transact(func(txn *crdt.Transaction) {
		p.text.Insert(txn, p.text.Len(), suffix, nil)
	}, "client-edit")
	return p.FullState()
}

func attMetaJSON(t *testing.T, meta AttachmentMeta) string {
	t.Helper()
	b, err := json.Marshal(meta)
	require.NoError(t, err)
	return string(b)
}

func countRows(t *testing.T, st *storepkg.Store, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, st.SQLDB().QueryRowContext(context.Background(), query, args...).Scan(&n))
	return n
}

func outboxCount(t *testing.T, st *storepkg.Store) int {
	t.Helper()
	return countRows(t, st, `SELECT COUNT(*) FROM outbox_prompts`)
}

func draftUpdateCount(t *testing.T, st *storepkg.Store, roomKey string) int {
	t.Helper()
	return countRows(t, st, `SELECT COUNT(*) FROM draft_updates WHERE room_key = ?`, roomKey)
}

func draftDocExists(t *testing.T, st *storepkg.Store, roomKey string) bool {
	t.Helper()
	return countRows(t, st, `SELECT COUNT(*) FROM draft_docs WHERE room_key = ?`, roomKey) > 0
}

func decodeJSONMap(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(raw, &m))
	return m
}

func contentTexts(t *testing.T, body map[string]any) []string {
	t.Helper()
	raw, ok := body["content"].([]any)
	require.True(t, ok, "body content must be an array, got %T", body["content"])
	var out []string
	for _, item := range raw {
		blk, ok := item.(map[string]any)
		require.True(t, ok)
		if blk["type"] == "text" {
			txt, _ := blk["text"].(string)
			out = append(out, txt)
		}
	}
	return out
}

func newConfig(clock *fakeClock) Config {
	return Config{Now: clock.Now}
}

func execTrigger(t *testing.T, st *storepkg.Store, ddl string) {
	t.Helper()
	_, err := st.SQLDB().ExecContext(context.Background(), ddl)
	require.NoError(t, err)
}

func runInTx(t *testing.T, st *storepkg.Store, fn func(ctx context.Context, tx bun.Tx) error) {
	t.Helper()
	require.NoError(t, st.Bun().RunInTx(context.Background(), nil, fn))
}

func countString(t *testing.T, st *storepkg.Store, query string, args ...any) string {
	t.Helper()
	var out string
	require.NoError(t, st.SQLDB().QueryRowContext(context.Background(), query, args...).Scan(&out))
	return out
}

// mustRoomText reads current in-memory room text via WithRoom.
func (m *RoomManager) mustRoomText(t *testing.T, key string) string {
	t.Helper()
	var text string
	require.NoError(t, m.WithRoom(context.Background(), key, func(r *Room) error {
		text = r.TextLocked()
		return nil
	}))
	return text
}

// mustReloadedRoomText loads a separate copy of the room straight from
// draft_docs + draft_updates and returns its text.
func (m *RoomManager) mustReloadedRoomText(t *testing.T, key string) string {
	t.Helper()
	r, err := m.loadRoomFromDB(context.Background(), key)
	require.NoError(t, err)
	t.Cleanup(func() {
		r.mu.Lock()
		r.destroyLocked()
		r.mu.Unlock()
	})
	return r.Text()
}

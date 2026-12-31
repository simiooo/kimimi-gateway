package sync

import (
	"context"
	"errors"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/stretchr/testify/require"
)

type stubSnapshotDoer struct {
	failAux bool
}

func (d stubSnapshotDoer) Do(ctx context.Context, method, path string, body []byte, extra map[string]string) (*upstream.UpstreamResponse, error) {
	mk := func(raw string) (*upstream.UpstreamResponse, error) {
		return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 0, Data: []byte(raw)}, nil
	}
	switch {
	case path == "/sessions/s1/agents/main/turns?page_size=50":
		return mk(`{"turns":[{"turn_id":"t1"}],"has_more":false}`)
	case path == "/sessions/s1":
		return mk(`{"id":"s1"}`)
	case d.failAux:
		return nil, errors.New("aux endpoint unavailable")
	case path == "/sessions/s1/context/summary?agent_id=main":
		return mk(`{"tokens":{"used":278067,"max":1048576}}`)
	case path == "/sessions/s1/prompts":
		return mk(`{"active":null,"queued":[{"prompt_id":"p1"}]}`)
	default:
		return &upstream.UpstreamResponse{HTTPStatus: 404, Code: 40400, Data: []byte(`{}`)}, nil
	}
}

func TestHTTPSnapshotLoaderPopulatesContextAndQueueStates(t *testing.T) {
	loader := NewHTTPSnapshotLoader(stubSnapshotDoer{}, 50)
	snap, err := loader(context.Background(), "s1", "main")
	require.NoError(t, err)
	ctxState, ok := snap.States["context"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, int64(278067), ctxState["context_tokens"])
	require.Equal(t, int64(1048576), ctxState["max_context_tokens"])

	queueState, ok := snap.States["queue"].(map[string]any)
	require.True(t, ok)
	inputs, ok := queueState["inputs"].([]any)
	require.True(t, ok)
	require.Len(t, inputs, 1)
}

func TestHTTPSnapshotLoaderAuxFailuresDoNotBlockSnapshot(t *testing.T) {
	loader := NewHTTPSnapshotLoader(stubSnapshotDoer{failAux: true}, 50)
	snap, err := loader(context.Background(), "s1", "main")
	require.NoError(t, err)
	require.Len(t, snap.Turns, 1)
	require.NotNil(t, snap.States["session"])
	require.NotContains(t, snap.States, "context")
	require.NotContains(t, snap.States, "queue")
}

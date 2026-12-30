package protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/simiooo/kimimi-gateway/protocol/gen"
)

func TestOpenAPIContract(t *testing.T) {
	raw, err := os.ReadFile("openapi.yaml")
	if err != nil {
		t.Fatalf("read openapi.yaml: %v", err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse openapi.yaml: %v", err)
	}

	version, _ := doc["openapi"].(string)
	if !strings.HasPrefix(version, "3.1") {
		t.Fatalf("openapi version = %q, want 3.1.x", version)
	}
	info, ok := doc["info"].(map[string]any)
	if !ok {
		t.Fatalf("missing info object")
	}
	if v, _ := info["version"].(string); v == "" {
		t.Fatalf("info.version is empty")
	}

	paths, ok := doc["paths"].(map[string]any)
	if !ok {
		t.Fatalf("missing paths object")
	}

	seenIDs := map[string]string{}
	opCount := 0
	for p, itemAny := range paths {
		item, ok := itemAny.(map[string]any)
		if !ok {
			t.Fatalf("path %s is not an object", p)
		}
		for method, opAny := range item {
			switch method {
			case "get", "post", "put", "patch", "delete":
			default:
				continue
			}
			op, ok := opAny.(map[string]any)
			if !ok {
				t.Fatalf("%s %s is not an object", method, p)
			}
			id, _ := op["operationId"].(string)
			if id == "" {
				t.Errorf("%s %s has empty operationId", strings.ToUpper(method), p)
			}
			if prev, dup := seenIDs[id]; dup && id != "" {
				t.Errorf("duplicate operationId %q at %s and %s %s", id, prev, strings.ToUpper(method), p)
			} else if id != "" {
				seenIDs[id] = strings.ToUpper(method) + " " + p
			}
			opCount++
		}
	}
	if opCount < 55 {
		t.Fatalf("operation count = %d, want >= 55", opCount)
	}

	wantOps := [][2]string{
		{"GET", "/healthz"},
		{"GET", "/readyz"},
		{"GET", "/connect"},
		{"GET", "/api/v1/auth/bootstrap-status"},
		{"POST", "/api/v1/auth/bootstrap"},
		{"POST", "/api/v1/auth/login"},
		{"POST", "/api/v1/auth/refresh"},
		{"POST", "/api/v1/auth/logout"},
		{"POST", "/api/v1/auth/register"},
		{"GET", "/api/v1/auth/pairing"},
		{"POST", "/api/v1/auth/pair"},
		{"POST", "/api/v1/auth/change-password"},
		{"GET", "/api/v1/auth/me"},
		{"GET", "/api/v1/admin/invites"},
		{"POST", "/api/v1/admin/invites"},
		{"DELETE", "/api/v1/admin/invites/{invite_id}"},
		{"GET", "/api/v1/admin/users"},
		{"POST", "/api/v1/admin/users"},
		{"PATCH", "/api/v1/admin/users/{user_id}"},
		{"POST", "/api/v1/admin/users/{user_id}:reset-password"},
		{"GET", "/api/v1/gateway/info"},
		{"GET", "/api/v1/meta"},
		{"GET", "/api/v1/sync/list"},
		{"GET", "/api/v1/projects"},
		{"GET", "/api/v1/projects/{workspace_id}/members"},
		{"PUT", "/api/v1/projects/{workspace_id}/members/{user_id}"},
		{"DELETE", "/api/v1/projects/{workspace_id}/members/{user_id}"},
		{"GET", "/api/v1/projects/{workspace_id}/join-requests"},
		{"POST", "/api/v1/projects/{workspace_id}/join-requests"},
		{"POST", "/api/v1/join-requests/{req_id}:approve"},
		{"POST", "/api/v1/join-requests/{req_id}:reject"},
		{"POST", "/api/v1/projects/{workspace_id}:archive"},
		{"POST", "/api/v1/projects/{workspace_id}:restore"},
		{"GET", "/api/v1/sessions"},
		{"POST", "/api/v1/sessions"},
		{"GET", "/api/v1/sessions/{session_id}"},
		{"POST", "/api/v1/sessions/{session_id}/profile"},
		{"GET", "/api/v1/sessions/{sid}/acl"},
		{"PUT", "/api/v1/sessions/{sid}/acl"},
		{"POST", "/api/v1/sessions/{sid}:markRead"},
		{"POST", "/api/v1/sessions/{sid}:archive"},
		{"POST", "/api/v1/sessions/{sid}:restore"},
		{"POST", "/api/v1/sessions/{sid}:delete"},
		{"POST", "/api/v1/sessions/{sid}:compact"},
		{"POST", "/api/v1/sessions/{sid}:undo"},
		{"POST", "/api/v1/sessions/{sid}:takeover"},
		{"POST", "/api/v1/sessions/{sid}/prompts:commit"},
		{"POST", "/api/v1/sessions/{sid}:stop"},
		{"POST", "/api/v1/sessions/{sid}:fork"},
		{"POST", "/api/v1/sessions/{sid}/agents/{aid}/queue:order"},
		{"POST", "/api/v1/sessions/{sid}/agents/{aid}/queue/{prompt_id}:abort"},
		{"GET", "/api/v1/sessions/{sid}/agents/{aid}/turns"},
		{"GET", "/api/v1/sessions/{session_id}/file-history/changes"},
		{"GET", "/api/v1/sessions/{session_id}/file-history/content"},
		{"POST", "/api/v1/sessions/{sid}/interactions/{interaction_id}"},
		{"GET", "/api/v1/drafts"},
		{"PUT", "/api/v1/attachments/{client_file_id}"},
		{"GET", "/api/v1/attachments/{client_file_id}"},
		{"GET", "/api/v1/attachments/{client_file_id}/thumb"},
		{"POST", "/api/v1/preview/manifest"},
		{"GET", "/api/v1/preview/file"},
		{"GET", "/api/v1/files/{file_id}"},
		{"GET", "/api/v1/sessions/{sid}/media/{file_id}"},
		{"POST", "/api/v1/jobs:query"},
		{"POST", "/api/v1/jobs/{job_id}:cancel"},
		{"POST", "/api/v1/jobs/{job_id}:retry"},
		{"GET", "/api/v1/outbox/{prompt_id}"},
		{"POST", "/api/v1/sessions/{sid}/outbox:withdraw"},
		{"GET", "/api/v1/sessions/{sid}/recovery-state"},
		{"POST", "/api/v1/sessions/{sid}/recovery:trigger"},
		{"POST", "/api/v1/sessions/{sid}/recovery:reset"},
		{"GET", "/api/v1/admin/overview"},
		{"GET", "/api/v1/admin/process"},
		{"POST", "/api/v1/admin/process:start"},
		{"POST", "/api/v1/admin/process:stop"},
		{"POST", "/api/v1/admin/process:restart"},
		{"GET", "/api/v1/admin/process/logs"},
		{"GET", "/api/v1/admin/connections"},
		{"POST", "/api/v1/admin/connections/{conn_id}:disconnect"},
		{"GET", "/api/v1/admin/events"},
		{"POST", "/api/v1/admin/diagnostics:export"},
		{"GET", "/api/v1/admin/diagnostics/{id}/download"},
		{"POST", "/api/v1/admin/sessions/{session_id}:resubscribe"},
		{"GET", "/api/v1/admin/queues"},
		{"POST", "/api/v1/admin/queues/{river_job_id}:retry"},
	}
	for _, want := range wantOps {
		item, ok := paths[want[1]].(map[string]any)
		if !ok {
			t.Errorf("missing path %s (for %s)", want[1], want[0])
			continue
		}
		op, ok := item[strings.ToLower(want[0])].(map[string]any)
		if !ok {
			t.Errorf("missing operation %s %s", want[0], want[1])
			continue
		}
		if id, _ := op["operationId"].(string); id == "" {
			t.Errorf("%s %s has no operationId", want[0], want[1])
		}
	}

	components, ok := doc["components"].(map[string]any)
	if !ok {
		t.Fatalf("missing components")
	}
	schemas, ok := components["schemas"].(map[string]any)
	if !ok {
		t.Fatalf("missing components.schemas")
	}
	for _, name := range []string{
		"Envelope", "ErrorEnvelope", "PromptCommitRequest", "StopSessionRequest",
		"ForkSessionRequest", "JobInfo", "OutboxPromptState", "PreviewManifest",
		"PreviewTarget", "GatewayErrorCode", "SessionAcl", "Project",
	} {
		if _, ok := schemas[name]; !ok {
			t.Errorf("missing component schema %s", name)
		}
	}
	if _, ok := components["securitySchemes"].(map[string]any); !ok {
		t.Errorf("missing securitySchemes")
	}
	params, ok := components["parameters"].(map[string]any)
	if !ok {
		t.Errorf("missing components.parameters")
	} else if _, ok := params["IdempotencyKey"]; !ok {
		t.Errorf("missing IdempotencyKey parameter")
	}
}

func TestGatewayErrorCodeHTTPStatus(t *testing.T) {
	want := map[int]int{
		42001: 409,
		42002: 409,
		42003: 409,
		42004: 409,
		42005: 409,
		42006: 409,
		42007: 403,
		42008: 413,
		42009: 409,
		42010: 403,
		42011: 409,
		42012: 403,
		42013: 426,
	}
	for code, status := range want {
		if got := HTTPStatusForGatewayCode(code); got != status {
			t.Errorf("HTTPStatusForGatewayCode(%d) = %d, want %d", code, got, status)
		}
	}
}

func TestWSProtocolConsistency(t *testing.T) {
	raw, err := os.ReadFile("ws-protocol.schema.json")
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	var doc struct {
		Schema string `json:"$schema"`
		Defs   struct {
			Channel struct {
				Enum []string `json:"enum"`
			} `json:"channel"`
			ClientTypeEnum struct {
				Enum []string `json:"enum"`
			} `json:"clientTypeEnum"`
			ServerTypeEnum struct {
				Enum []string `json:"enum"`
			} `json:"serverTypeEnum"`
			ClientEnvelope struct {
				OneOf []any `json:"oneOf"`
			} `json:"clientEnvelope"`
			ServerEnvelope struct {
				OneOf []any `json:"oneOf"`
			} `json:"serverEnvelope"`
		} `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse schema: %v", err)
	}
	if !strings.Contains(doc.Schema, "2020-12") {
		t.Errorf("$schema = %q, want draft 2020-12", doc.Schema)
	}

	wantChannels := []string{"sync", "collab", "admin", "presence", "system"}
	if !sameStringSet(doc.Defs.Channel.Enum, wantChannels) {
		t.Errorf("schema channel enum = %v, want %v", doc.Defs.Channel.Enum, wantChannels)
	}

	wantClient := []string{
		"sub.sync", "unsub", "sync.digest", "composer.commit_send", "composer.cancel_delivery",
		"collab.sync", "collab.awareness",
		"task.watch", "task.unwatch", "task.stop", "task.background",
		"ping",
		"admin.diag.subscribe", "admin.diag.unsubscribe", "admin.logs.subscribe", "admin.events.subscribe",
	}
	wantServer := []string{
		"response", "pong",
		"sync.ready", "sync.snapshot", "sync.catchup", "sync.reset_required", "sync.resync_required",
		"digest_ack", "ev",
		"session_summary.updated", "interaction_decided", "draft.bound", "draft.expired_restored",
		"prompt_delivery", "job.updated", "process.state_changed", "gateway.notice", "presence.state",
		"access.revoked", "admin.diag.snapshot", "admin.log.line",
		"stop.completed", "read_state", "side_chat.added", "queue_stale_flags",
	}

	// Constants referenced explicitly so compile fails if any constant is removed.
	constsClient := []string{
		string(MsgSubSync), string(MsgUnsub), string(MsgSyncDigest),
		string(MsgComposerCommitSend), string(MsgComposerCancelDelivery),
		string(MsgCollabSync), string(MsgCollabAwareness),
		string(MsgTaskWatch), string(MsgTaskUnwatch), string(MsgTaskStop), string(MsgTaskBackground),
		string(MsgPing),
		string(MsgAdminDiagSubscribe), string(MsgAdminDiagUnsubscribe),
		string(MsgAdminLogsSubscribe), string(MsgAdminEventsSubscribe),
	}
	constsServer := []string{
		string(MsgResponse), string(MsgPong),
		string(MsgSyncReady), string(MsgSyncSnapshot), string(MsgSyncCatchup),
		string(MsgSyncResetRequired), string(MsgSyncResyncRequired),
		string(MsgDigestAck), string(MsgEv),
		string(MsgSessionSummaryUpdate), string(MsgInteractionDecided),
		string(MsgDraftBound), string(MsgDraftExpiredRestored),
		string(MsgPromptDelivery), string(MsgJobUpdated), string(MsgProcessStateChanged),
		string(MsgGatewayNotice), string(MsgPresenceState), string(MsgAccessRevoked),
		string(MsgAdminDiagSnapshot), string(MsgAdminLogLine),
		string(MsgStopCompleted), string(MsgReadState), string(MsgSideChatAdded), string(MsgQueueStaleFlags),
	}

	if !sameStringSet(doc.Defs.ClientTypeEnum.Enum, wantClient) {
		t.Errorf("schema client enum mismatch:\ngot  %v\nwant %v", doc.Defs.ClientTypeEnum.Enum, wantClient)
	}
	if !sameStringSet(doc.Defs.ServerTypeEnum.Enum, wantServer) {
		t.Errorf("schema server enum mismatch:\ngot  %v\nwant %v", doc.Defs.ServerTypeEnum.Enum, wantServer)
	}
	if !sameStringSet(ClientMessageTypes, wantClient) {
		t.Errorf("ClientMessageTypes mismatch: %v", ClientMessageTypes)
	}
	if !sameStringSet(ServerMessageTypes, wantServer) {
		t.Errorf("ServerMessageTypes mismatch: %v", ServerMessageTypes)
	}
	if !sameStringSet(constsClient, wantClient) {
		t.Errorf("client constants mismatch: %v", constsClient)
	}
	if !sameStringSet(constsServer, wantServer) {
		t.Errorf("server constants mismatch: %v", constsServer)
	}
	if len(doc.Defs.ClientEnvelope.OneOf) != len(wantClient) {
		t.Errorf("clientEnvelope oneOf count = %d, want %d", len(doc.Defs.ClientEnvelope.OneOf), len(wantClient))
	}
	if len(doc.Defs.ServerEnvelope.OneOf) != len(wantServer) {
		t.Errorf("serverEnvelope oneOf count = %d, want %d", len(doc.Defs.ServerEnvelope.OneOf), len(wantServer))
	}
}

func TestEnvelopeRoundTrip(t *testing.T) {
	payload := json.RawMessage(`{"session_id":"sess-1","agent_id":"main","cursor":"eyJlcG9jaCI6ImUxIn0.7"}`)
	bin := []byte{0x00, 0x01, 0x02, 0x7f, 0x80, 0xff}
	env := Envelope{
		Type:      string(MsgCollabSync),
		RequestID: "req-1",
		Channel:   ChannelCollab,
		Payload:   payload,
		Bin:       bin,
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	var wire map[string]any
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatalf("unmarshal wire: %v", err)
	}
	binStr, ok := wire["bin"].(string)
	if !ok {
		t.Fatalf("bin is not string: %T", wire["bin"])
	}
	decoded, err := base64.StdEncoding.DecodeString(binStr)
	if err != nil {
		t.Fatalf("bin is not valid base64: %v", err)
	}
	if !bytes.Equal(decoded, bin) {
		t.Fatalf("decoded bin mismatch: %x != %x", decoded, bin)
	}
	if wire["channel"] != string(ChannelCollab) {
		t.Fatalf("channel = %v", wire["channel"])
	}
	if wire["type"] != string(MsgCollabSync) {
		t.Fatalf("type = %v", wire["type"])
	}
	if _, ok := wire["payload"].(map[string]any); !ok {
		t.Fatalf("payload not encoded as object: %T", wire["payload"])
	}

	var back Envelope
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if back.Type != env.Type || back.RequestID != env.RequestID || back.Channel != env.Channel {
		t.Fatalf("envelope scalar mismatch: %+v", back)
	}
	if !bytes.Equal(back.Bin, env.Bin) {
		t.Fatalf("bin round-trip mismatch: %x != %x", back.Bin, env.Bin)
	}
	if !jsonEqual(back.Payload, env.Payload) {
		t.Fatalf("payload round-trip mismatch: %s != %s", back.Payload, env.Payload)
	}
}

func TestGeneratedModelsSmoke(t *testing.T) {
	ps := gen.PromptCommitRequestPayloadSource("consume_room")
	commit := gen.PromptCommitRequest{
		PromptId:      "01JPROMPT",
		PayloadSource: &ps,
	}
	assertJSONRoundTrip(t, "PromptCommitRequest", commit, map[string]any{
		"prompt_id":      "01JPROMPT",
		"payload_source": "consume_room",
	})

	stop := gen.StopSessionRequest{
		Scope:                gen.StopSessionRequestScope("all_pending"),
		IncludeGatewayOutbox: boolPtr(true),
	}
	assertJSONRoundTrip(t, "StopSessionRequest", stop, map[string]any{
		"scope":                  "all_pending",
		"include_gateway_outbox": true,
	})

	turnID := "turn-42"
	fork := gen.ForkSessionRequest{
		Mode:   gen.ForkSessionRequestMode("fork_after"),
		TurnId: &turnID,
	}
	assertJSONRoundTrip(t, "ForkSessionRequest", fork, map[string]any{
		"mode":    "fork_after",
		"turn_id": "turn-42",
	})

	job := gen.JobInfo{
		JobId:     "01JJOB",
		Kind:      "prompt_delivery",
		State:     gen.JobInfoState("queued"),
		CreatedAt: "2026-12-29T12:00:00Z",
		UpdatedAt: "2026-12-29T12:00:01Z",
	}
	assertJSONRoundTrip(t, "JobInfo", job, map[string]any{
		"job_id":     "01JJOB",
		"kind":       "prompt_delivery",
		"state":      "queued",
		"created_at": "2026-12-29T12:00:00Z",
	})
}

func assertJSONRoundTrip(t *testing.T, name string, v any, want map[string]any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%s marshal: %v", name, err)
	}
	if len(raw) == 0 || string(raw) == "{}" {
		t.Fatalf("%s produced empty JSON", name)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("%s unmarshal: %v", name, err)
	}
	for k, wantVal := range want {
		got, ok := m[k]
		if !ok {
			t.Errorf("%s missing key %q in %s", name, k, raw)
			continue
		}
		if got != wantVal {
			t.Errorf("%s key %q = %v, want %v", name, k, got, wantVal)
		}
	}
}

func boolPtr(v bool) *bool { return &v }

func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[string]int, len(a))
	for _, s := range a {
		m[s]++
	}
	for _, s := range b {
		m[s]--
	}
	for _, n := range m {
		if n != 0 {
			return false
		}
	}
	return true
}

func jsonEqual(a, b []byte) bool {
	var av, bv any
	if err := json.Unmarshal(a, &av); err != nil {
		return false
	}
	if err := json.Unmarshal(b, &bv); err != nil {
		return false
	}
	return jsonDeepEqual(av, bv)
}

func jsonDeepEqual(a, b any) bool {
	aa, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(aa, bb)
}

package protocol

import "encoding/json"

// Channel identifies the logical WebSocket channel of a gateway envelope.
type Channel string

const (
	ChannelSync     Channel = "sync"
	ChannelCollab   Channel = "collab"
	ChannelAdmin    Channel = "admin"
	ChannelPresence Channel = "presence"
	ChannelSystem   Channel = "system"
)

// MessageType enumerates all gateway WebSocket message type values.
type MessageType string

const (
	// Client -> Server
	MsgSubSync                MessageType = "sub.sync"
	MsgUnsub                  MessageType = "unsub"
	MsgSyncDigest             MessageType = "sync.digest"
	MsgComposerCommitSend     MessageType = "composer.commit_send"
	MsgComposerCancelDelivery MessageType = "composer.cancel_delivery"
	MsgCollabSync             MessageType = "collab.sync"
	MsgCollabAwareness        MessageType = "collab.awareness"
	MsgTaskWatch              MessageType = "task.watch"
	MsgTaskUnwatch            MessageType = "task.unwatch"
	MsgTaskStop               MessageType = "task.stop"
	MsgTaskBackground         MessageType = "task.background"
	MsgPing                   MessageType = "ping"
	MsgAdminDiagSubscribe     MessageType = "admin.diag.subscribe"
	MsgAdminDiagUnsubscribe   MessageType = "admin.diag.unsubscribe"
	MsgAdminLogsSubscribe     MessageType = "admin.logs.subscribe"
	MsgAdminEventsSubscribe   MessageType = "admin.events.subscribe"
	// Server -> Client
	MsgResponse             MessageType = "response"
	MsgPong                 MessageType = "pong"
	MsgSyncReady            MessageType = "sync.ready"
	MsgSyncSnapshot         MessageType = "sync.snapshot"
	MsgSyncCatchup          MessageType = "sync.catchup"
	MsgSyncResetRequired    MessageType = "sync.reset_required"
	MsgSyncResyncRequired   MessageType = "sync.resync_required"
	MsgDigestAck            MessageType = "digest_ack"
	MsgEv                   MessageType = "ev"
	MsgSessionSummaryUpdate MessageType = "session_summary.updated"
	MsgInteractionDecided   MessageType = "interaction_decided"
	MsgDraftBound           MessageType = "draft.bound"
	MsgDraftExpiredRestored MessageType = "draft.expired_restored"
	MsgPromptDelivery       MessageType = "prompt_delivery"
	MsgJobUpdated           MessageType = "job.updated"
	MsgProcessStateChanged  MessageType = "process.state_changed"
	MsgGatewayNotice        MessageType = "gateway.notice"
	MsgPresenceState        MessageType = "presence.state"
	MsgAccessRevoked        MessageType = "access.revoked"
	MsgAdminDiagSnapshot    MessageType = "admin.diag.snapshot"
	MsgAdminLogLine         MessageType = "admin.log.line"
	MsgStopCompleted        MessageType = "stop.completed"
	MsgReadState            MessageType = "read_state"
	MsgSideChatAdded        MessageType = "side_chat.added"
	MsgQueueStaleFlags      MessageType = "queue_stale_flags"
)

// ClientMessageTypes lists every C->S message type in ws-protocol.schema.json.
var ClientMessageTypes = []string{
	string(MsgSubSync),
	string(MsgUnsub),
	string(MsgSyncDigest),
	string(MsgComposerCommitSend),
	string(MsgComposerCancelDelivery),
	string(MsgCollabSync),
	string(MsgCollabAwareness),
	string(MsgTaskWatch),
	string(MsgTaskUnwatch),
	string(MsgTaskStop),
	string(MsgTaskBackground),
	string(MsgPing),
	string(MsgAdminDiagSubscribe),
	string(MsgAdminDiagUnsubscribe),
	string(MsgAdminLogsSubscribe),
	string(MsgAdminEventsSubscribe),
}

// ServerMessageTypes lists every S->C message type in ws-protocol.schema.json.
var ServerMessageTypes = []string{
	string(MsgResponse),
	string(MsgPong),
	string(MsgSyncReady),
	string(MsgSyncSnapshot),
	string(MsgSyncCatchup),
	string(MsgSyncResetRequired),
	string(MsgSyncResyncRequired),
	string(MsgDigestAck),
	string(MsgEv),
	string(MsgSessionSummaryUpdate),
	string(MsgInteractionDecided),
	string(MsgDraftBound),
	string(MsgDraftExpiredRestored),
	string(MsgPromptDelivery),
	string(MsgJobUpdated),
	string(MsgProcessStateChanged),
	string(MsgGatewayNotice),
	string(MsgPresenceState),
	string(MsgAccessRevoked),
	string(MsgAdminDiagSnapshot),
	string(MsgAdminLogLine),
	string(MsgStopCompleted),
	string(MsgReadState),
	string(MsgSideChatAdded),
	string(MsgQueueStaleFlags),
}

// Envelope is the outer WebSocket frame envelope (§22.5(C)).
type Envelope struct {
	Type      string          `json:"type"`
	RequestID string          `json:"request_id,omitempty"`
	Channel   Channel         `json:"channel"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Bin       []byte          `json:"bin,omitempty"`
}

type SubSyncPayload struct {
	SessionID string   `json:"session_id"`
	AgentID   string   `json:"agent_id,omitempty"`
	AgentIDs  []string `json:"agent_ids,omitempty"`
	Cursor    string   `json:"cursor,omitempty"`
}

type UnsubPayload struct {
	SessionID string   `json:"session_id"`
	AgentID   string   `json:"agent_id,omitempty"`
	AgentIDs  []string `json:"agent_ids,omitempty"`
}

type DigestItem struct {
	SessionID string `json:"session_id"`
	AgentID   string `json:"agent_id,omitempty"`
	Cursor    string `json:"cursor"`
}

type SyncDigestPayload struct {
	Items   []DigestItem `json:"items"`
	ListRev int64        `json:"list_rev"`
}

type SyncHeadMarker struct {
	Cursor      string `json:"cursor"`
	LastTurnID  string `json:"last_turn_id,omitempty"`
	UpdatedAtMs int64  `json:"updated_at_ms"`
}

type ContentSource struct {
	Kind      string `json:"kind"`
	URL       string `json:"url,omitempty"`
	MediaType string `json:"media_type,omitempty"`
	Data      string `json:"data,omitempty"`
	FileID    string `json:"file_id,omitempty"`
	Path      string `json:"path,omitempty"`
}

type ContentBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Source    *ContentSource  `json:"source,omitempty"`
	FileID    string          `json:"file_id,omitempty"`
	Path      string          `json:"path,omitempty"`
	Name      string          `json:"name,omitempty"`
	MediaType string          `json:"media_type,omitempty"`
	Size      int64           `json:"size,omitempty"`
	ToolUseID string          `json:"tool_call_id,omitempty"`
	ToolName  string          `json:"tool_name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	Output    json.RawMessage `json:"output,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	Signature string          `json:"signature,omitempty"`
}

type PromptSkillActivation struct {
	Name string `json:"name"`
	Path string `json:"path,omitempty"`
	Args string `json:"args,omitempty"`
}

type ComposerCommitSendPayload struct {
	PromptID        string                  `json:"prompt_id"`
	PayloadSource   string                  `json:"payload_source,omitempty"`
	AgentID         string                  `json:"agent_id,omitempty"`
	ClientYjsUpdate []byte                  `json:"client_yjs_update,omitempty"`
	Content         []ContentBlock          `json:"content,omitempty"`
	Skills          []PromptSkillActivation `json:"skills,omitempty"`
	Delivery        string                  `json:"delivery,omitempty"`
	Metadata        map[string]interface{}  `json:"metadata,omitempty"`
}

type ComposerCancelDeliveryPayload struct {
	PromptID  string `json:"prompt_id"`
	SessionID string `json:"session_id,omitempty"`
	AgentID   string `json:"agent_id,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

type CollabSyncPayload struct {
	RoomKey       string `json:"room_key,omitempty"`
	SessionID     string `json:"session_id,omitempty"`
	AgentID       string `json:"agent_id,omitempty"`
	DraftULID     string `json:"draft_ulid,omitempty"`
	SchemaVersion int    `json:"schema_version,omitempty"`
}

type CollabAwarenessPayload struct {
	RoomKey   string `json:"room_key,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	AgentID   string `json:"agent_id,omitempty"`
	ClientID  string `json:"client_id,omitempty"`
}

type TaskCommandPayload struct {
	SessionID   string `json:"session_id"`
	AgentID     string `json:"agent_id,omitempty"`
	TaskID      string `json:"task_id,omitempty"`
	SinceOffset int64  `json:"since_offset,omitempty"`
	TailBytes   int    `json:"tail_bytes,omitempty"`
}

type PingPayload struct {
	TsMs int64 `json:"ts_ms,omitempty"`
}

type AdminSubscriptionPayload struct {
	Topics  []string `json:"topics,omitempty"`
	Tail    int      `json:"tail,omitempty"`
	SinceID int64    `json:"since_id,omitempty"`
}

type ResponsePayload struct {
	Code    int             `json:"code"`
	Msg     string          `json:"msg,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
	Details json.RawMessage `json:"details,omitempty"`
}

type SyncReadyPayload struct {
	SessionID  string         `json:"session_id,omitempty"`
	AgentID    string         `json:"agent_id,omitempty"`
	Mode       string         `json:"mode"`
	Cursor     string         `json:"cursor"`
	HeadMarker SyncHeadMarker `json:"head_marker"`
	Epoch      string         `json:"epoch,omitempty"`
	CurrentSeq int64          `json:"current_seq,omitempty"`
}

type SyncEvent struct {
	Seq     int64           `json:"seq"`
	Cursor  string          `json:"cursor,omitempty"`
	Type    string          `json:"type,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type SyncSnapshotPayload struct {
	SessionID  string                     `json:"session_id"`
	AgentID    string                     `json:"agent_id"`
	Epoch      string                     `json:"epoch"`
	BaseSeq    int64                      `json:"base_seq"`
	Cursor     string                     `json:"cursor"`
	HeadMarker SyncHeadMarker             `json:"head_marker"`
	Turns      []json.RawMessage          `json:"turns"`
	HasMore    bool                       `json:"has_more"`
	States     map[string]json.RawMessage `json:"states"`
}

type SyncCatchupPayload struct {
	SessionID  string         `json:"session_id"`
	AgentID    string         `json:"agent_id"`
	Events     []SyncEvent    `json:"events"`
	Cursor     string         `json:"cursor"`
	HeadMarker SyncHeadMarker `json:"head_marker"`
}

type SyncResetRequiredPayload struct {
	SessionID string `json:"session_id,omitempty"`
	AgentID   string `json:"agent_id,omitempty"`
	Reason    string `json:"reason"`
}

type SyncResyncRequiredPayload struct {
	SessionID string `json:"session_id,omitempty"`
	AgentID   string `json:"agent_id,omitempty"`
	Reason    string `json:"reason"`
}

type DigestChannelRef struct {
	SessionID string `json:"session_id"`
	AgentID   string `json:"agent_id,omitempty"`
}

type DigestAckPayload struct {
	Ok            bool               `json:"ok"`
	ResetChannels []DigestChannelRef `json:"reset_channels,omitempty"`
	ListReset     bool               `json:"list_reset,omitempty"`
	Head          *SyncHeadMarker    `json:"head,omitempty"`
	ListRev       int64              `json:"list_rev,omitempty"`
}

type EvFramePayload struct {
	SessionID  string          `json:"session_id,omitempty"`
	AgentID    string          `json:"agent_id,omitempty"`
	ChannelSeq int64           `json:"channel_seq,omitempty"`
	LastCursor string          `json:"last_cursor"`
	Payload    json.RawMessage `json:"payload"`
}

type SessionSummary struct {
	ID                   string `json:"id,omitempty"`
	Title                string `json:"title,omitempty"`
	WorkspaceID          string `json:"workspace_id,omitempty"`
	Activity             string `json:"activity,omitempty"`
	Busy                 bool   `json:"busy,omitempty"`
	Compacting           bool   `json:"compacting,omitempty"`
	PendingInteraction   string `json:"pending_interaction,omitempty"`
	PendingApprovalCount int    `json:"pending_approval_count,omitempty"`
	PendingQuestionCount int    `json:"pending_question_count,omitempty"`
	LastTurnOutcome      string `json:"last_turn_outcome,omitempty"`
	Unread               bool   `json:"unread,omitempty"`
	UnreadCount          int    `json:"unread_count,omitempty"`
	RunningSubagentCount int    `json:"running_subagent_count,omitempty"`
	SideChatCount        int    `json:"side_chat_count,omitempty"`
	UpdatedAtMs          int64  `json:"updated_at_ms,omitempty"`
}

type SessionSummaryUpdatedPayload struct {
	SessionID string          `json:"session_id"`
	Summary   *SessionSummary `json:"summary,omitempty"`
	Activity  string          `json:"activity,omitempty"`
	Busy      bool            `json:"busy,omitempty"`
	Unread    bool            `json:"unread,omitempty"`
}

type InteractionDecidedEvent struct {
	SessionID     string `json:"session_id"`
	InteractionID string `json:"interaction_id"`
	Outcome       string `json:"outcome"`
	DecidedBy     string `json:"decided_by,omitempty"`
	DecidedAtMs   int64  `json:"decided_at_ms,omitempty"`
}

type DraftBoundEvent struct {
	DraftULID string `json:"draft_ulid"`
	SessionID string `json:"session_id"`
}

type DraftExpiredRestoredEvent struct {
	PromptID       string `json:"prompt_id"`
	SessionID      string `json:"session_id"`
	AgentID        string `json:"agent_id,omitempty"`
	UserID         string `json:"user_id,omitempty"`
	Reason         string `json:"reason,omitempty"`
	ContentPreview string `json:"content_preview,omitempty"`
	RestoredAtMs   int64  `json:"restored_at_ms,omitempty"`
}

type JobError struct {
	Code      int                    `json:"code,omitempty"`
	Message   string                 `json:"message,omitempty"`
	Retryable bool                   `json:"retryable,omitempty"`
	Details   map[string]interface{} `json:"details,omitempty"`
}

type PromptDeliveryPayload struct {
	PromptID      string    `json:"prompt_id"`
	SessionID     string    `json:"session_id,omitempty"`
	AgentID       string    `json:"agent_id,omitempty"`
	State         string    `json:"state"`
	AcceptedAs    string    `json:"accepted_as,omitempty"`
	DeliveryState string    `json:"delivery_state,omitempty"`
	Error         *JobError `json:"error,omitempty"`
}

type PromptDeliveryEvent struct {
	PromptID   string    `json:"prompt_id"`
	SessionID  string    `json:"session_id,omitempty"`
	AgentID    string    `json:"agent_id,omitempty"`
	State      string    `json:"state"`
	AcceptedAs string    `json:"accepted_as,omitempty"`
	Error      *JobError `json:"error,omitempty"`
}

type JobProgress struct {
	Current int    `json:"current,omitempty"`
	Total   int    `json:"total,omitempty"`
	Label   string `json:"label,omitempty"`
}

type JobUpdatedEvent struct {
	JobID     string                 `json:"job_id"`
	Kind      string                 `json:"kind"`
	State     string                 `json:"state"`
	Progress  *JobProgress           `json:"progress,omitempty"`
	SessionID string                 `json:"session_id,omitempty"`
	CreatedAt string                 `json:"created_at,omitempty"`
	UpdatedAt string                 `json:"updated_at,omitempty"`
	Error     *JobError              `json:"error,omitempty"`
	Result    map[string]interface{} `json:"result,omitempty"`
}

type ProcessStateChangedEvent struct {
	State  string `json:"state"`
	Mode   string `json:"mode,omitempty"`
	Pid    int    `json:"pid,omitempty"`
	Reason string `json:"reason,omitempty"`
	AtMs   int64  `json:"at_ms,omitempty"`
}

type GatewayNoticeEvent struct {
	Code           int    `json:"code,omitempty"`
	Severity       string `json:"severity,omitempty"`
	Message        string `json:"message"`
	Action         string `json:"action,omitempty"`
	UpstreamStatus string `json:"upstream_status,omitempty"`
	AtMs           int64  `json:"at_ms,omitempty"`
}

type PresenceParticipant struct {
	UserID      string `json:"user_id"`
	DisplayName string `json:"display_name,omitempty"`
	AvatarColor string `json:"avatar_color,omitempty"`
	State       string `json:"state,omitempty"`
}

type PresenceStateEvent struct {
	SessionID string                `json:"session_id,omitempty"`
	RoomKey   string                `json:"room_key,omitempty"`
	Users     []PresenceParticipant `json:"users"`
}

type AccessRevokedEvent struct {
	Scope       string `json:"scope"`
	WorkspaceID string `json:"workspace_id,omitempty"`
	SessionID   string `json:"session_id,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

type AdminDiagSnapshotEvent struct {
	TsMs    int64                  `json:"ts_ms,omitempty"`
	Metrics map[string]interface{} `json:"metrics,omitempty"`
}

type AdminLogLineEvent struct {
	TsMs   int64  `json:"ts_ms,omitempty"`
	Level  string `json:"level,omitempty"`
	Source string `json:"source,omitempty"`
	Line   string `json:"line"`
}

type AdminLogLinePayload = AdminLogLineEvent

type StopCompletedEvent struct {
	SessionID                 string   `json:"session_id"`
	Scope                     string   `json:"scope"`
	WithdrawnCount            int      `json:"withdrawn_count,omitempty"`
	WithdrawnPromptIDs        []string `json:"withdrawn_prompt_ids,omitempty"`
	GatewayOutboxPendingCount int      `json:"gateway_outbox_pending_count,omitempty"`
}

type ReadStateEvent struct {
	SessionID    string `json:"session_id"`
	LastReadAtMs int64  `json:"last_read_at_ms,omitempty"`
	Unread       bool   `json:"unread,omitempty"`
}

type SideChatAddedEvent struct {
	SessionID   string `json:"session_id"`
	AgentID     string `json:"agent_id"`
	CreatedBy   string `json:"created_by,omitempty"`
	Title       string `json:"title,omitempty"`
	CreatedAtMs int64  `json:"created_at_ms,omitempty"`
}

type QueueStaleItem struct {
	PromptID string `json:"prompt_id"`
	WaitedMs int64  `json:"waited_ms,omitempty"`
	Stale    bool   `json:"stale"`
}

type QueueStaleFlagsEvent struct {
	SessionID string           `json:"session_id"`
	AgentID   string           `json:"agent_id,omitempty"`
	Items     []QueueStaleItem `json:"items"`
}

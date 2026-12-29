package sessions

import "encoding/json"

// CreateSessionRequest is the POST /api/v1/sessions body (openapi
// CreateSessionRequest). draft_ulid is Gateway-only idempotency metadata and is
// never forwarded to upstream.
type CreateSessionRequest struct {
	DraftULID     string         `json:"draft_ulid,omitempty"`
	WorkspaceID   string         `json:"workspace_id,omitempty"`
	WorkspaceRoot string         `json:"workspace_root,omitempty"`
	Title         string         `json:"title,omitempty"`
	Metadata      map[string]any `json:"metadata,omitempty"`
	AgentConfig   map[string]any `json:"agent_config,omitempty"`
	Worktree      map[string]any `json:"worktree,omitempty"`
	Hidden        *bool          `json:"hidden,omitempty"`
}

type CreateSessionData struct {
	State     string         `json:"state"`
	DraftULID string         `json:"draft_ulid"`
	SessionID string         `json:"session_id,omitempty"`
	Session   map[string]any `json:"session,omitempty"`
	JobID     string         `json:"job_id,omitempty"`
}

type CreateSessionAcceptedData struct {
	State     string `json:"state"`
	DraftULID string `json:"draft_ulid"`
	SessionID string `json:"session_id,omitempty"`
	JobID     string `json:"job_id"`
}

type ProfileUpdateRequest struct {
	Title               *string          `json:"title,omitempty"`
	Metadata            map[string]any   `json:"metadata,omitempty"`
	AgentConfig         map[string]any   `json:"agent_config,omitempty"`
	ExpectedFieldRev    map[string]int64 `json:"expected_field_rev,omitempty"`
	ExpectedMetadataRev *int64           `json:"expected_metadata_rev,omitempty"`
}

type ProfileUpdateData struct {
	Session map[string]any `json:"session"`
	Agent   map[string]any `json:"agent"`
}

type SessionAclMember struct {
	UserID      string `json:"user_id"`
	Username    string `json:"username,omitempty"`
	DisplayName string `json:"display_name,omitempty"`
	Role        string `json:"role"`
}

type SessionAcl struct {
	SessionID   string             `json:"session_id"`
	Visibility  string             `json:"visibility"`
	Members     []SessionAclMember `json:"members"`
	UpdatedAtMs int64              `json:"updated_at_ms"`
}

type SessionAclUpdateRequest struct {
	Visibility string             `json:"visibility"`
	Members    []SessionAclMember `json:"members"`
}

type MarkReadRequest struct {
	LastReadSeq int64 `json:"last_read_seq,omitempty"`
	ReadAtMs    int64 `json:"read_at_ms,omitempty"`
}

type MarkReadData struct {
	SessionID    string `json:"session_id"`
	Unread       bool   `json:"unread"`
	LastReadAtMs int64  `json:"last_read_at_ms"`
}

type SessionActionData struct {
	SessionID string `json:"session_id"`
	Action    string `json:"action"`
	Archived  *bool  `json:"archived,omitempty"`
	Deleted   *bool  `json:"deleted,omitempty"`
	JobID     string `json:"job_id,omitempty"`
}

type CompactRequest struct {
	PromptID    string `json:"prompt_id,omitempty"`
	Instruction string `json:"instruction,omitempty"`
}

type CompactData struct {
	AcceptedAs string `json:"accepted_as"`
	PromptID   string `json:"prompt_id"`
	JobID      string `json:"job_id,omitempty"`
}

type UndoRequest struct {
	TurnID          string   `json:"turn_id"`
	ExpectedTurnIDs []string `json:"expected_turn_ids,omitempty"`
}

type UndoData struct {
	RemovedTurnIDs []string `json:"removed_turn_ids"`
	Trimmed        bool     `json:"trimmed"`
}

type TakeoverRequest struct {
	Mode      string `json:"mode,omitempty"`
	RequestID string `json:"request_id,omitempty"`
}

type TakeoverData struct {
	SessionID string `json:"session_id"`
	Status    string `json:"status"`
	RequestID string `json:"request_id,omitempty"`
}

type BtwRequest struct {
	ClientRequestID string `json:"client_request_id,omitempty"`
	Title           string `json:"title,omitempty"`
}

type BtwData struct {
	AgentID   string `json:"agent_id"`
	SessionID string `json:"session_id"`
}

type ForkSessionRequest struct {
	Mode   string `json:"mode"`
	TurnID string `json:"turn_id,omitempty"`
	Title  string `json:"title,omitempty"`
}

type ForkSessionData struct {
	State            string         `json:"state"`
	Mode             string         `json:"mode,omitempty"`
	NewSessionID     string         `json:"new_session_id,omitempty"`
	Session          map[string]any `json:"session,omitempty"`
	ForkedFromTurnID string         `json:"forked_from_turn_id,omitempty"`
	NewTurnID        string         `json:"new_turn_id,omitempty"`
	Trimmed          *bool          `json:"trimmed,omitempty"`
	JobID            string         `json:"job_id,omitempty"`
}

type ForkSessionAcceptedData struct {
	State        string `json:"state"`
	Mode         string `json:"mode,omitempty"`
	JobID        string `json:"job_id"`
	NewSessionID string `json:"new_session_id,omitempty"`
	DraftULID    string `json:"draft_ulid,omitempty"`
}

type QueueOrderRequest struct {
	Mode             string   `json:"mode"`
	PromptID         string   `json:"prompt_id,omitempty"`
	BeforePromptID   string   `json:"before_prompt_id,omitempty"`
	OrderedPromptIDs []string `json:"ordered_prompt_ids,omitempty"`
	BaseQueueRev     int64    `json:"base_queue_rev"`
}

type QueueMoveRequest struct {
	BeforePromptID string `json:"before_prompt_id,omitempty"`
}

type QueueMoveOp struct {
	PromptID       string `json:"prompt_id"`
	BeforePromptID string `json:"before_prompt_id,omitempty"`
}

type AgentQueueSnapshot struct {
	SessionID         string           `json:"session_id,omitempty"`
	AgentID           string           `json:"agent_id"`
	Inputs            []map[string]any `json:"inputs"`
	CanceledPromptIDs []string         `json:"canceled_prompt_ids,omitempty"`
	QueueRev          int64            `json:"queue_rev"`
	ReorderedBy       map[string]any   `json:"reordered_by,omitempty"`
}

type QueueOrderData struct {
	Applied              bool               `json:"applied"`
	Reason               string             `json:"reason,omitempty"`
	MovedCount           int                `json:"moved_count,omitempty"`
	SkippedPromptIDs     []string           `json:"skipped_prompt_ids,omitempty"`
	MergedWithConcurrent bool               `json:"merged_with_concurrent,omitempty"`
	Moves                []QueueMoveOp      `json:"moves,omitempty"`
	Queue                AgentQueueSnapshot `json:"queue"`
}

type QueueAbortData struct {
	PromptID string              `json:"prompt_id"`
	Aborted  bool                `json:"aborted"`
	Queue    *AgentQueueSnapshot `json:"queue,omitempty"`
}

// SessionList mirrors openapi SessionList.
type SessionList struct {
	Items        []map[string]any `json:"items"`
	PageToken    string           `json:"page_token,omitempty"`
	HasMore      bool             `json:"has_more,omitempty"`
	NextBeforeID string           `json:"next_before_id,omitempty"`
}

// ListOptions captures the whitelisted GET /api/v1/sessions query parameters.
type ListOptions struct {
	WorkspaceID    string
	Archived       string
	ArchivedOnly   string
	IncludeArchive string
	HasPrompt      string
	Busy           string
	Activity       []string
	UpdatedAfter   string
	UpdatedBefore  string
	Query          string
	Sort           string
	View           string
	PageToken      string
	BeforeID       string
	AfterID        string
	PageSize       string
}

// forkOp is the persisted fork_operations row.
type forkOp struct {
	UserID           string
	IdempotencyKey   string
	RequestHash      string
	SourceSessionID  string
	Mode             string
	TurnID           string
	TurnIndex        *int64
	Title            string
	WorkspaceID      string
	NewSessionID     string
	Step             string
	State            string
	Trimmed          bool
	SeedText         string
	SeedApplied      bool
	ResponseJSON     string
	JobID            string
	ForkedFromTurnID string
	NewTurnID        string
	DriverToken      string
	DriverUntilMs    int64
	ErrorCode        int
	ErrorMessage     string
	LastError        string
	CreatedAtMs      int64
	UpdatedAtMs      int64
}

type draftBinding struct {
	UserID         string
	DraftULID      string
	IdempotencyKey string
	RequestHash    string
	State          string
	SessionID      string
	WorkspaceID    string
	JobID          string
	ResponseJSON   string
	ErrorCode      int
	ErrorMessage   string
	CreatedAtMs    int64
	UpdatedAtMs    int64
}

type actionIdemRow struct {
	UserID       string
	IdemKey      string
	Endpoint     string
	RequestHash  string
	State        string
	OwnerToken   string
	ResponseJSON string
	ErrorCode    int
	ErrorMessage string
	UpdatedAtMs  int64
}

type sideChatRow struct {
	UserID          string
	SessionID       string
	ClientRequestID string
	State           string
	AgentID         string
	Title           string
	ResponseJSON    string
	ErrorCode       int
	ErrorMessage    string
	UpdatedAtMs     int64
}

type gatewayFlags struct {
	SessionID         string
	ArchivedByGateway bool
	UpstreamArchived  bool
	PreparingFork     bool
	PreparingUntilMs  int64
	MetadataRev       int64
	UpdatedAtMs       int64
}

type readState struct {
	UserID       string
	SessionID    string
	LastReadSeq  int64
	LastReadAtMs int64
}

type upstreamErrorEnvelope struct {
	Code      int             `json:"code"`
	Msg       string          `json:"msg"`
	Data      json.RawMessage `json:"data"`
	RequestID string          `json:"request_id"`
}

type turnPage struct {
	Turns   []map[string]any `json:"turns"`
	HasMore bool             `json:"has_more"`
}

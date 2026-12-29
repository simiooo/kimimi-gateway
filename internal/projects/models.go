package projects

import (
	"context"
	"encoding/json"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

// ProjectSummary is the Gateway project projection aligned with the
// protocol/openapi.yaml Project schema plus the extra fields required by
// docs/PLAN.md §17.1 (busy/pending counts) and the ACL projection.
type ProjectSummary struct {
	WorkspaceID             string           `json:"workspace_id"`
	ProjectID               string           `json:"project_id,omitempty"`
	Name                    string           `json:"name"`
	CustomName              string           `json:"custom_name,omitempty"`
	Root                    string           `json:"root,omitempty"`
	AdditionalDirs          []string         `json:"additional_dirs"`
	Archived                bool             `json:"archived"`
	Claimed                 bool             `json:"claimed"`
	IsMember                bool             `json:"is_member"`
	Unclaimed               bool             `json:"unclaimed"`
	MyRole                  string           `json:"my_role"`
	SessionCount            int              `json:"session_count"`
	BusySessionCount        int              `json:"busy_session_count"`
	PendingInteractionCount int              `json:"pending_interaction_count"`
	AggregateActivity       *ProjectActivity `json:"aggregate_activity,omitempty"`
	IconBadge               string           `json:"icon_badge,omitempty"`
	CreatedAtMs             int64            `json:"created_at_ms,omitempty"`
	UpdatedAtMs             int64            `json:"updated_at_ms,omitempty"`
	// ExistingSessionsCwdUnchanged is only emitted on SetPrimaryDir responses
	// to remind clients that existing session cwd anchors never drift (§20.6).
	ExistingSessionsCwdUnchanged bool `json:"existing_sessions_cwd_unchanged,omitempty"`
}

// ProjectActivity mirrors the protocol ProjectActivity schema. Busy sessions
// map to Running and pending interactions map to Approvals for the aggregate
// badge summary; detailed per-kind counts come from list_projection.
type ProjectActivity struct {
	Approvals  int `json:"approvals,omitempty"`
	Questions  int `json:"questions,omitempty"`
	Running    int `json:"running,omitempty"`
	Compacting int `json:"compacting,omitempty"`
	Background int `json:"background,omitempty"`
	Unread     int `json:"unread,omitempty"`
	Failed     int `json:"failed,omitempty"`
}

// ProjectList is the list envelope data payload ({projects: [...]}).
type ProjectList struct {
	Projects []ProjectSummary `json:"projects"`
}

// ProjectDetail is returned by GetProject. Anonymous embedding flattens all
// ProjectSummary fields into the same JSON object.
type ProjectDetail struct {
	ProjectSummary
	Kind         string `json:"kind,omitempty"`
	MemberCount  int    `json:"member_count"`
	Trusted      *bool  `json:"trusted,omitempty"`
	CreatedAt    string `json:"created_at,omitempty"`
	LastOpenedAt string `json:"last_opened_at,omitempty"`
}

// ListOptions controls ListProjects filtering.
type ListOptions struct {
	IncludeArchived bool
	Query           string
}

// CreateProjectInput is the POST /api/v1/projects request body.
type CreateProjectInput struct {
	Root                string                  `json:"root"`
	Name                string                  `json:"name,omitempty"`
	AdditionalDirs      []string                `json:"additional_dirs,omitempty"`
	IdempotencyKey      string                  `json:"idempotency_key,omitempty"`
	CreateRootIfMissing bool                    `json:"create_root_if_missing,omitempty"`
	OwnerUserID         string                  `json:"owner_user_id,omitempty"`
	Members             map[string]tenancy.Role `json:"members,omitempty"`
}

// UpdateProjectInput is the PATCH /api/v1/projects/{workspace_id} body.
type UpdateProjectInput struct {
	Name           *string   `json:"name,omitempty"`
	AdditionalDirs *[]string `json:"additional_dirs,omitempty"`
	MetadataRev    *int64    `json:"metadata_rev,omitempty"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
}

// ArchiveResult is returned by ArchiveProject / RestoreProject.
type ArchiveResult struct {
	WorkspaceID string `json:"workspace_id"`
	Archived    bool   `json:"archived"`
	Changed     bool   `json:"changed"`
}

// Member is a project ACL member row.
type Member struct {
	WorkspaceID string `json:"workspace_id"`
	UserID      string `json:"user_id"`
	Username    string `json:"username,omitempty"`
	DisplayName string `json:"display_name,omitempty"`
	Role        string `json:"role"`
	AddedAtMs   int64  `json:"added_at_ms,omitempty"`
}

// MemberList is the GET members data payload.
type MemberList struct {
	WorkspaceID string   `json:"workspace_id"`
	Members     []Member `json:"members"`
}

// JoinRequest is a project join request row. ID is serialized as req_id to
// match the frozen OpenAPI JoinRequest schema.
type JoinRequest struct {
	ID              string `json:"req_id"`
	WorkspaceID     string `json:"workspace_id"`
	RequesterUserID string `json:"requester_user_id"`
	Username        string `json:"username,omitempty"`
	RequestedRole   string `json:"requested_role,omitempty"`
	Message         string `json:"message,omitempty"`
	Status          string `json:"status"`
	DecidedBy       string `json:"decided_by,omitempty"`
	DecidedAtMs     *int64 `json:"decided_at_ms,omitempty"`
	CreatedAtMs     int64  `json:"created_at_ms"`
	UpdatedAtMs     int64  `json:"updated_at_ms,omitempty"`
}

// JoinRequestList is the GET join-requests data payload.
type JoinRequestList struct {
	WorkspaceID string        `json:"workspace_id"`
	Requests    []JoinRequest `json:"requests"`
}

// BrowseEntry is one directory entry returned by fs::browse.
type BrowseEntry struct {
	Name  string `json:"name"`
	Path  string `json:"path"`
	IsDir bool   `json:"is_dir"`
}

// BrowseResult mirrors upstream fs::browse data.
type BrowseResult struct {
	Path    string        `json:"path"`
	Parent  *string       `json:"parent"`
	Entries []BrowseEntry `json:"entries"`
}

// HomeResult mirrors upstream fs::home data after ACL filtering.
type HomeResult struct {
	Home        string   `json:"home"`
	RecentRoots []string `json:"recent_roots"`
}

// MkdirResult mirrors upstream fs::mkdir data.
type MkdirResult struct {
	Path string `json:"path"`
}

// SuggestItem mirrors upstream fs::suggest item.
type SuggestItem struct {
	Path           string  `json:"path"`
	Name           string  `json:"name"`
	Kind           string  `json:"kind"`
	Score          float64 `json:"score"`
	MatchPositions []int   `json:"match_positions"`
}

// SuggestResult mirrors upstream fs::suggest data.
type SuggestResult struct {
	Items     []SuggestItem `json:"items"`
	Truncated bool          `json:"truncated"`
}

// UIPreferences is the filtered GET /ui-preferences data payload. Values are
// raw JSON so unknown/upstream keys and their exact types are preserved.
type UIPreferences struct {
	Revision int                        `json:"revision"`
	Values   map[string]json.RawMessage `json:"values"`
}

// UIPreferenceOp is one operation from a PATCH /ui-preferences request.
type UIPreferenceOp struct {
	Op    string          `json:"op"`
	Key   string          `json:"key"`
	Field string          `json:"field,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
}

// PatchUIPreferencesRequest is the PATCH /ui-preferences request body.
type PatchUIPreferencesRequest struct {
	Ops      []UIPreferenceOp `json:"ops"`
	ClientID string           `json:"client_id,omitempty"`
}

// PatchUIPreferencesResult is the PATCH /ui-preferences data payload.
type PatchUIPreferencesResult struct {
	Revision   int            `json:"revision"`
	Changed    map[string]any `json:"changed"`
	IgnoredOps int            `json:"ignored_ops,omitempty"`
}

// ClaimWorkspaceRequest is the POST /projects/{id}:claim body.
type ClaimWorkspaceRequest struct {
	OwnerUserID string            `json:"owner_user_id,omitempty"`
	Members     map[string]string `json:"members,omitempty"`
}

// UpstreamGateway is the minimal upstream HTTP client surface this package
// needs. *upstream.Client satisfies it directly; ClientGateway is a thin
// explicit adapter for wiring.
type UpstreamGateway interface {
	Do(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*upstream.UpstreamResponse, error)
}

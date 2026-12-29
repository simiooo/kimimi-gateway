package tenancy

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func mustResolver(t *testing.T, store ACLStore, policy string) *Resolver {
	t.Helper()
	r, err := NewResolver(store, PolicyConfig{UnclaimedPolicy: policy})
	if err != nil {
		t.Fatalf("NewResolver(%q): %v", policy, err)
	}
	return r
}

func TestRoleLevelAndValidity(t *testing.T) {
	cases := []struct {
		role  Role
		level int
		valid bool
	}{
		{RoleNone, 0, false},
		{RoleViewer, 1, true},
		{RoleEditor, 2, true},
		{RoleOwner, 3, true},
		{Role("superadmin"), 0, false},
		{Role("VIEWER"), 0, false},
	}
	for _, tc := range cases {
		if got := tc.role.Level(); got != tc.level {
			t.Errorf("role %q Level()=%d want %d", tc.role, got, tc.level)
		}
		if got := tc.role.Valid(); got != tc.valid {
			t.Errorf("role %q Valid()=%v want %v", tc.role, got, tc.valid)
		}
	}
	admin := Principal{UserID: "a", SystemRole: SystemRoleAdmin}
	member := Principal{UserID: "m", SystemRole: SystemRoleMember}
	if !admin.IsAdmin() || member.IsAdmin() {
		t.Fatalf("IsAdmin mismatch: admin=%v member=%v", admin.IsAdmin(), member.IsAdmin())
	}
	if (Principal{UserID: "x"}).IsAdmin() {
		t.Fatalf("empty SystemRole must not be admin")
	}
}

func TestAdminBypassUnclaimed(t *testing.T) {
	store := NewFakeACLStore()
	r := mustResolver(t, store, "admin_only")
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}
	refs := []ResourceRef{
		{WorkspaceID: "tui-workspace-unknown"},
		{SessionID: "tui-session-unknown"},
		{WorkspaceID: "wsX", SessionID: "sX"},
		{},
	}
	for _, ref := range refs {
		d, err := r.Resolve(context.Background(), admin, ref)
		if err != nil {
			t.Fatalf("admin resolve %+v err=%v", ref, err)
		}
		if !d.Allowed || !d.IsAdminBypass || d.Role != RoleOwner ||
			!d.CanRead || !d.CanWrite || !d.CanManageMetadata || !d.CanManageACL {
			t.Fatalf("admin decision %+v ref=%+v not full bypass", d, ref)
		}
		if d.Reason != ReasonAdminBypass {
			t.Fatalf("reason=%q want %q", d.Reason, ReasonAdminBypass)
		}
	}
	// Admin bypass must not depend on the store being configured.
	rNil := &Resolver{Store: nil}
	d, err := rNil.Resolve(context.Background(), admin, ResourceRef{WorkspaceID: "x"})
	if err != nil || !d.Allowed || !d.IsAdminBypass {
		t.Fatalf("admin with nil store: decision=%+v err=%v", d, err)
	}
}

func TestUnclaimedPolicies(t *testing.T) {
	member := Principal{UserID: "u1", SystemRole: SystemRoleMember}
	other := Principal{UserID: "u2", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}
	ref := ResourceRef{WorkspaceID: "unclaimed-tui-ws"}

	type wantDecision struct {
		allowed     bool
		role        Role
		read        bool
		write       bool
		metadata    bool
		acl         bool
		adminBypass bool
		reason      string
	}
	cases := []struct {
		name   string
		policy string
		actor  Principal
		want   wantDecision
	}{
		{
			name:   "empty policy equals admin_only denies member",
			policy: "",
			actor:  member,
			want:   wantDecision{reason: ReasonUnclaimedAdminOnlyDenied},
		},
		{
			name:   "admin_only denies member",
			policy: "admin_only",
			actor:  member,
			want:   wantDecision{reason: ReasonUnclaimedAdminOnlyDenied},
		},
		{
			name:   "admin_only allows admin bypass",
			policy: "admin_only",
			actor:  admin,
			want:   wantDecision{allowed: true, role: RoleOwner, read: true, write: true, metadata: true, acl: true, adminBypass: true, reason: ReasonAdminBypass},
		},
		{
			name:   "open allows member read/write as editor without ACL admin",
			policy: "open",
			actor:  member,
			want:   wantDecision{allowed: true, role: RoleEditor, read: true, write: true, metadata: true, acl: false, reason: ReasonUnclaimedOpen},
		},
		{
			name:   "owner policy allows designated owner",
			policy: "owner:u1",
			actor:  member,
			want:   wantDecision{allowed: true, role: RoleOwner, read: true, write: true, metadata: true, acl: true, reason: ReasonUnclaimedOwnerMatch},
		},
		{
			name:   "owner policy denies other member",
			policy: "owner:u1",
			actor:  other,
			want:   wantDecision{reason: ReasonUnclaimedOwnerDenied},
		},
		{
			name:   "owner policy admin bypass",
			policy: "owner:u1",
			actor:  admin,
			want:   wantDecision{allowed: true, role: RoleOwner, read: true, write: true, metadata: true, acl: true, adminBypass: true, reason: ReasonAdminBypass},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := mustResolver(t, NewFakeACLStore(), tc.policy)
			d, err := r.Resolve(context.Background(), tc.actor, ref)
			if err != nil {
				t.Fatalf("Resolve err=%v", err)
			}
			if d.Allowed != tc.want.allowed || d.Role != tc.want.role ||
				d.CanRead != tc.want.read || d.CanWrite != tc.want.write ||
				d.CanManageMetadata != tc.want.metadata || d.CanManageACL != tc.want.acl ||
				d.IsAdminBypass != tc.want.adminBypass || d.Reason != tc.want.reason {
				t.Fatalf("decision=%+v want %+v", d, tc.want)
			}
		})
	}
}

func TestNewResolverPolicyValidation(t *testing.T) {
	for _, valid := range []string{"", "admin_only", "open", "owner:u1", "owner:user-123"} {
		if _, err := NewResolver(NewFakeACLStore(), PolicyConfig{UnclaimedPolicy: valid}); err != nil {
			t.Errorf("NewResolver(%q) unexpected error: %v", valid, err)
		}
	}
	for _, invalid := range []string{"everyone", "OPEN", "owner:", "owner: u1", "owner:u1 ", "admin-only"} {
		if _, err := NewResolver(NewFakeACLStore(), PolicyConfig{UnclaimedPolicy: invalid}); !errors.Is(err, ErrInvalidUnclaimedPolicy) {
			t.Errorf("NewResolver(%q) err=%v want ErrInvalidUnclaimedPolicy", invalid, err)
		}
	}
	// A Resolver constructed as a literal (bypassing NewResolver) must still
	// fail closed with a config error.
	r := &Resolver{Store: NewFakeACLStore(), Config: PolicyConfig{UnclaimedPolicy: "bogus"}}
	d, err := r.Resolve(context.Background(), Principal{UserID: "u1", SystemRole: SystemRoleMember}, ResourceRef{WorkspaceID: "ws"})
	if !errors.Is(err, ErrInvalidUnclaimedPolicy) || d.Allowed {
		t.Fatalf("literal resolver bogus policy: decision=%+v err=%v", d, err)
	}
}

func TestProjectACLInheritanceAndIsolation(t *testing.T) {
	store := NewFakeACLStore()
	store.SetProjectRole("ws1", "owner1", RoleOwner)
	store.SetProjectRole("ws1", "editor1", RoleEditor)
	store.SetProjectRole("ws1", "viewer1", RoleViewer)
	store.SetProjectRole("ws2", "owner2", RoleOwner)
	store.SetSessionWorkspace("s1", "ws1")
	store.SetSessionWorkspace("s2", "ws2")
	store.SetProjectRole("ws1", "invalidRole", Role("ghost"))
	r := mustResolver(t, store, "admin_only")

	type check struct {
		name    string
		user    string
		ref     ResourceRef
		allowed bool
		role    Role
		read    bool
		write   bool
		meta    bool
		acl     bool
		reason  string
	}
	checks := []check{
		{"owner inherits full rights", "owner1", ResourceRef{WorkspaceID: "ws1"}, true, RoleOwner, true, true, true, true, ReasonProjectInherited},
		{"editor inherits read/write/meta", "editor1", ResourceRef{WorkspaceID: "ws1"}, true, RoleEditor, true, true, true, false, ReasonProjectInherited},
		{"viewer inherits read only", "viewer1", ResourceRef{WorkspaceID: "ws1"}, true, RoleViewer, true, false, false, false, ReasonProjectInherited},
		{"session resolves workspace and inherits", "editor1", ResourceRef{SessionID: "s1"}, true, RoleEditor, true, true, true, false, ReasonProjectInherited},
		{"non member denied in claimed project", "owner2", ResourceRef{WorkspaceID: "ws1"}, false, RoleNone, false, false, false, false, ReasonACLDenied},
		{"owner of ws2 has no rights in ws1 session", "owner2", ResourceRef{SessionID: "s1"}, false, RoleNone, false, false, false, false, ReasonACLDenied},
		{"unknown project member denied", "nobody", ResourceRef{WorkspaceID: "ws1"}, false, RoleNone, false, false, false, false, ReasonACLDenied},
		{"invalid stored role fails closed", "invalidRole", ResourceRef{WorkspaceID: "ws1"}, false, RoleNone, false, false, false, false, ReasonACLDenied},
		{"ws2 owner isolated", "owner2", ResourceRef{SessionID: "s2"}, true, RoleOwner, true, true, true, true, ReasonProjectInherited},
		{"unclaimed workspace denied by default", "editor1", ResourceRef{WorkspaceID: "ws-tui"}, false, RoleNone, false, false, false, false, ReasonUnclaimedAdminOnlyDenied},
	}
	for _, tc := range checks {
		t.Run(tc.name, func(t *testing.T) {
			d, err := r.Resolve(context.Background(), Principal{UserID: tc.user, SystemRole: SystemRoleMember}, tc.ref)
			if err != nil {
				t.Fatalf("Resolve err=%v", err)
			}
			if d.Allowed != tc.allowed || d.Role != tc.role || d.CanRead != tc.read ||
				d.CanWrite != tc.write || d.CanManageMetadata != tc.meta ||
				d.CanManageACL != tc.acl || d.Reason != tc.reason {
				t.Fatalf("decision=%+v want %+v", d, tc)
			}
		})
	}
}

func TestSessionMembersACLStrictOverride(t *testing.T) {
	store := NewFakeACLStore()
	store.SetSessionWorkspace("s1", "ws1")
	store.SetProjectRole("ws1", "proj-owner", RoleOwner)
	store.SetProjectRole("ws1", "proj-editor", RoleEditor)
	store.SetProjectRole("ws1", "proj-viewer", RoleViewer)
	store.SetSessionACL("s1", "members", map[string]Role{
		"sess-viewer": RoleViewer,
		"sess-editor": RoleEditor,
		"sess-owner":  RoleOwner,
		"sess-ghost":  Role("ghost"),
	})
	r := mustResolver(t, store, "admin_only")
	member := func(id string) Principal { return Principal{UserID: id, SystemRole: SystemRoleMember} }

	type want struct {
		allowed bool
		role    Role
		read    bool
		write   bool
		meta    bool
		acl     bool
		reason  string
	}
	cases := []struct {
		name string
		user string
		want want
	}{
		{
			name: "session viewer can read not write",
			user: "sess-viewer",
			want: want{allowed: true, role: RoleViewer, read: true, reason: ReasonSessionMember},
		},
		{
			name: "session editor can read write metadata not acl",
			user: "sess-editor",
			want: want{allowed: true, role: RoleEditor, read: true, write: true, meta: true, reason: ReasonSessionMember},
		},
		{
			name: "session owner row never grants ACL admin",
			user: "sess-owner",
			want: want{allowed: true, role: RoleOwner, read: true, write: true, meta: true, reason: ReasonSessionMember},
		},
		{
			name: "project editor not in session members is denied (no fallback)",
			user: "proj-editor",
			want: want{reason: ReasonACLDenied},
		},
		{
			name: "project viewer not in session members is denied",
			user: "proj-viewer",
			want: want{reason: ReasonACLDenied},
		},
		{
			name: "stranger denied",
			user: "stranger",
			want: want{reason: ReasonACLDenied},
		},
		{
			name: "invalid member role fails closed",
			user: "sess-ghost",
			want: want{reason: ReasonACLDenied},
		},
		{
			name: "project owner not in members retains management only",
			user: "proj-owner",
			want: want{allowed: true, role: RoleOwner, read: false, write: false, meta: false, acl: true, reason: ReasonSessionProjectOwnerManageOnly},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, err := r.Resolve(context.Background(), member(tc.user), ResourceRef{SessionID: "s1"})
			if err != nil {
				t.Fatalf("Resolve err=%v", err)
			}
			if d.Allowed != tc.want.allowed || d.Role != tc.want.role ||
				d.CanRead != tc.want.read || d.CanWrite != tc.want.write ||
				d.CanManageMetadata != tc.want.meta || d.CanManageACL != tc.want.acl ||
				d.Reason != tc.want.reason {
				t.Fatalf("decision=%+v want %+v", d, tc.want)
			}
		})
	}

	// Project owner management right must not become write access through the
	// convenience helper: managing ACL != bypassing session ACL to send prompts.
	canWrite, err := r.CanWriteSession(context.Background(), member("proj-owner"), "s1")
	if err != nil || canWrite {
		t.Fatalf("project owner CanWriteSession=%v err=%v want false,nil", canWrite, err)
	}
	canManage := false
	if canManage, err = r.CanManageProjectMembers(context.Background(), member("proj-owner"), "ws1"); err != nil || !canManage {
		t.Fatalf("project owner CanManageProjectMembers=%v err=%v want true,nil", canManage, err)
	}
	// Session editor cannot write via ACL bypass either is not necessary to check;
	// verify editor can write.
	canWrite, err = r.CanWriteSession(context.Background(), member("sess-editor"), "s1")
	if err != nil || !canWrite {
		t.Fatalf("session editor CanWriteSession=%v err=%v want true,nil", canWrite, err)
	}
}

func TestSessionACLInheritedMode(t *testing.T) {
	store := NewFakeACLStore()
	store.SetSessionWorkspace("s-inherited", "ws1")
	store.SetProjectRole("ws1", "alice", RoleEditor)
	store.SetSessionACL("s-inherited", "inherited", map[string]Role{"bob": RoleOwner})
	r := mustResolver(t, store, "admin_only")

	d, err := r.Resolve(context.Background(), Principal{UserID: "alice", SystemRole: SystemRoleMember}, ResourceRef{SessionID: "s-inherited"})
	if err != nil || !d.Allowed || !d.CanWrite || d.Reason != ReasonProjectInherited {
		t.Fatalf("inherited mode alice decision=%+v err=%v", d, err)
	}
	// Members listed in an inherited ACL must not be consulted.
	d, err = r.Resolve(context.Background(), Principal{UserID: "bob", SystemRole: SystemRoleMember}, ResourceRef{SessionID: "s-inherited"})
	if err != nil || d.Allowed {
		t.Fatalf("inherited mode bob must not be granted by members map: decision=%+v err=%v", d, err)
	}
}

func TestSessionMembersUnclaimedProjectNoFallback(t *testing.T) {
	store := NewFakeACLStore()
	store.SetSessionWorkspace("s-tui", "ws-tui")
	store.SetSessionACL("s-tui", "members", map[string]Role{"alice": RoleViewer})
	r := mustResolver(t, store, "owner:u1")
	// Even though unclaimed policy would make u1 an owner, custom session ACL
	// only lets a *project ACL* owner retain management; u1 is not a member.
	d, err := r.Resolve(context.Background(), Principal{UserID: "u1", SystemRole: SystemRoleMember}, ResourceRef{SessionID: "s-tui"})
	if err != nil || d.Allowed {
		t.Fatalf("u1 non-member custom session decision=%+v err=%v want denied", d, err)
	}
}

func TestResolveErrors(t *testing.T) {
	store := NewFakeACLStore()
	store.SetSessionACL("s-unknown-mode", "weird", nil)
	store.SetSessionWorkspace("s-unknown-mode", "ws1")
	store.SetProjectRole("ws1", "u1", RoleViewer)
	r := mustResolver(t, store, "admin_only")
	ctx := context.Background()
	u1 := Principal{UserID: "u1", SystemRole: SystemRoleMember}

	if _, err := r.Resolve(ctx, u1, ResourceRef{}); !errors.Is(err, ErrInvalidResource) {
		t.Fatalf("empty ref err=%v want ErrInvalidResource", err)
	}
	if _, err := (&Resolver{}).Resolve(ctx, u1, ResourceRef{WorkspaceID: "ws"}); !errors.Is(err, ErrNoStore) {
		t.Fatalf("nil store err=%v want ErrNoStore", err)
	}
	if d, err := r.Resolve(ctx, u1, ResourceRef{SessionID: "missing"}); !errors.Is(err, ErrNotFound) || d.Allowed || d.Reason != ReasonSessionNotFound {
		t.Fatalf("missing session decision=%+v err=%v", d, err)
	}
	if d, err := r.Resolve(ctx, u1, ResourceRef{SessionID: "s-unknown-mode"}); err == nil || d.Allowed {
		t.Fatalf("unknown session ACL mode decision=%+v err=%v want error", d, err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.Resolve(canceled, u1, ResourceRef{WorkspaceID: "ws1"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err=%v want context.Canceled", err)
	}
}

func TestResolverStoreErrorPropagation(t *testing.T) {
	boom := errors.New("boom")
	failing := &failingStore{err: boom}
	r := mustResolver(t, failing, "admin_only")
	ctx := context.Background()
	u1 := Principal{UserID: "u1", SystemRole: SystemRoleMember}
	cases := []ResourceRef{
		{WorkspaceID: "ws1"},
		{SessionID: "s1"},
	}
	for _, ref := range cases {
		if _, err := r.Resolve(ctx, u1, ref); !errors.Is(err, boom) {
			t.Errorf("Resolve(%+v) err=%v want boom", ref, err)
		}
	}
	if _, err := r.FilterVisibleWorkspaces(ctx, u1, nil, []string{"ws1"}); !errors.Is(err, boom) {
		t.Errorf("FilterVisibleWorkspaces err=%v want boom", err)
	}
	if _, err := r.FilterSessionsForList(ctx, u1, "", []SessionSummary{{SessionID: "s1", WorkspaceID: "ws1"}}); !errors.Is(err, boom) {
		t.Errorf("FilterSessionsForList err=%v want boom", err)
	}
	if _, err := r.ShouldQueryUpstream(ctx, u1, "ws1"); !errors.Is(err, boom) {
		t.Errorf("ShouldQueryUpstream err=%v want boom", err)
	}
	// Admin bypass must not touch a failing store.
	if d, err := r.Resolve(ctx, Principal{UserID: "root", SystemRole: SystemRoleAdmin}, ResourceRef{WorkspaceID: "ws1"}); err != nil || !d.Allowed {
		t.Errorf("admin bypass with failing store decision=%+v err=%v", d, err)
	}
}

// failingStore always returns its configured error.
type failingStore struct {
	err error
}

func (f *failingStore) ResolveSessionWorkspace(context.Context, string) (string, error) {
	return "", f.err
}
func (f *failingStore) ProjectMembership(context.Context, string, string) (Role, bool, error) {
	return RoleNone, false, f.err
}
func (f *failingStore) SessionACLMode(context.Context, string) (string, bool, error) {
	return "", false, f.err
}
func (f *failingStore) SessionMemberRole(context.Context, string, string) (Role, bool, error) {
	return RoleNone, false, f.err
}
func (f *failingStore) ProjectOwnerCount(context.Context, string) (int, error) {
	return 0, f.err
}

// emptyWorkspaceStore returns an empty workspace with a nil error.
type emptyWorkspaceStore struct{ failingStore }

func (e *emptyWorkspaceStore) ResolveSessionWorkspace(context.Context, string) (string, error) {
	return "", nil
}

func TestResolveSessionEmptyWorkspaceError(t *testing.T) {
	r := mustResolver(t, &emptyWorkspaceStore{}, "admin_only")
	d, err := r.Resolve(context.Background(), Principal{UserID: "u1", SystemRole: SystemRoleMember}, ResourceRef{SessionID: "s1"})
	if !errors.Is(err, ErrNotFound) || d.Allowed || d.Reason != ReasonSessionNotFound {
		t.Fatalf("empty workspace decision=%+v err=%v", d, err)
	}
}

func TestConvenienceHelpers(t *testing.T) {
	store := NewFakeACLStore()
	store.SetProjectRole("ws1", "owner", RoleOwner)
	store.SetProjectRole("ws1", "editor", RoleEditor)
	store.SetProjectRole("ws1", "viewer", RoleViewer)
	store.SetProjectRole("ws2", "owner2", RoleOwner)
	store.SetProjectRole("ws2", "editor2", RoleEditor)
	store.SetProjectRole("ws3", "viewer3", RoleViewer)
	store.SetSessionWorkspace("s1", "ws1")
	store.SetSessionWorkspace("s-open", "ws-unclaimed")
	store.SetSessionACL("s-open", "members", map[string]Role{"editor": RoleEditor})
	r := mustResolver(t, store, "admin_only")
	ctx := context.Background()
	member := func(id string) Principal { return Principal{UserID: id, SystemRole: SystemRoleMember} }

	// CanWriteSession basics.
	if w, err := r.CanWriteSession(ctx, member("editor"), "s1"); err != nil || !w {
		t.Fatalf("editor CanWriteSession=%v err=%v", w, err)
	}
	if w, err := r.CanWriteSession(ctx, member("viewer"), "s1"); err != nil || w {
		t.Fatalf("viewer CanWriteSession=%v err=%v", w, err)
	}
	if w, err := r.CanWriteSession(ctx, Principal{UserID: "root", SystemRole: SystemRoleAdmin}, "s-anything"); err != nil || !w {
		t.Fatalf("admin CanWriteSession=%v err=%v", w, err)
	}
	if w, err := r.CanWriteSession(ctx, member("editor"), "missing"); !errors.Is(err, ErrNotFound) || w {
		t.Fatalf("missing CanWriteSession=%v err=%v", w, err)
	}

	// CanManageProjectMembers matrix: owner or admin only.
	manageCases := []struct {
		name string
		p    Principal
		ws   string
		want bool
	}{
		{"project owner", member("owner"), "ws1", true},
		{"project editor", member("editor"), "ws1", false},
		{"project viewer", member("viewer"), "ws1", false},
		{"admin", Principal{UserID: "root", SystemRole: SystemRoleAdmin}, "ws1", true},
		{"unclaimed admin_only", member("owner"), "ws-tui", false},
		{"empty ws", member("owner"), "", false},
	}
	for _, tc := range manageCases {
		got, err := r.CanManageProjectMembers(ctx, tc.p, tc.ws)
		if err != nil || got != tc.want {
			t.Errorf("%s: CanManageProjectMembers=%v err=%v want %v", tc.name, got, err, tc.want)
		}
	}
	rOwnerPolicy := mustResolver(t, store, "owner:special")
	if ok, err := rOwnerPolicy.CanManageProjectMembers(ctx, member("special"), "ws-tui"); err != nil || !ok {
		t.Fatalf("unclaimed owner policy CanManageProjectMembers=%v err=%v want true", ok, err)
	}
	rOpen := mustResolver(t, store, "open")
	if ok, err := rOpen.CanManageProjectMembers(ctx, member("anyone"), "ws-tui"); err != nil || ok {
		t.Fatalf("open policy CanManageProjectMembers=%v err=%v want false", ok, err)
	}
}

func TestFilterVisibleWorkspaces(t *testing.T) {
	store := NewFakeACLStore()
	store.SetProjectRole("ws1", "alice", RoleOwner)
	store.SetProjectRole("ws2", "alice", RoleViewer)
	store.SetProjectRole("ws3", "bob", RoleOwner)
	store.SetSessionWorkspace("s-unclaimed", "ws-tui")
	r := mustResolver(t, store, "admin_only")
	ctx := context.Background()
	alice := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	bob := Principal{UserID: "bob", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}

	cases := []struct {
		name       string
		actor      Principal
		requested  []string
		candidates []string
		want       []string
	}{
		{
			name:       "no requested filters candidates by visibility",
			actor:      alice,
			candidates: []string{"ws1", "ws2", "ws3", "ws-tui", "", "ws1"},
			want:       []string{"ws1", "ws2"},
		},
		{
			name:       "requested visible id returned",
			actor:      alice,
			requested:  []string{"ws2"},
			candidates: []string{"ws1", "ws2", "ws3"},
			want:       []string{"ws2"},
		},
		{
			name:       "requested invisible id yields empty non-nil slice",
			actor:      alice,
			requested:  []string{"ws3"},
			candidates: []string{"ws1", "ws2", "ws3"},
			want:       []string{},
		},
		{
			name:       "requested mix keeps only visible",
			actor:      alice,
			requested:  []string{"ws3", "ws1", "ws-tui", "ws1"},
			candidates: []string{"ws1", "ws2", "ws3"},
			want:       []string{"ws1"},
		},
		{
			name:       "bob sees only his candidate",
			actor:      bob,
			candidates: []string{"ws1", "ws2", "ws3"},
			want:       []string{"ws3"},
		},
		{
			name:       "admin keeps requested",
			actor:      admin,
			requested:  []string{"ws9", "ws1", "ws9"},
			candidates: []string{"ws1"},
			want:       []string{"ws9", "ws1"},
		},
		{
			name:       "admin keeps candidates deduped",
			actor:      admin,
			candidates: []string{"ws2", "", "ws1", "ws2"},
			want:       []string{"ws2", "ws1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := r.FilterVisibleWorkspaces(ctx, tc.actor, tc.requested, tc.candidates)
			if err != nil {
				t.Fatalf("err=%v", err)
			}
			if got == nil {
				t.Fatalf("result must be non-nil slice")
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got=%v want=%v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("got=%v want=%v", got, tc.want)
				}
			}
		})
	}
	if _, err := r.FilterVisibleWorkspaces(context.Background(), alice, nil, nil); err != nil {
		t.Fatalf("empty candidate list err=%v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.FilterVisibleWorkspaces(canceled, alice, nil, []string{"ws1"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled FilterVisibleWorkspaces err=%v", err)
	}
}

func TestShouldQueryUpstream(t *testing.T) {
	store := NewFakeACLStore()
	store.SetProjectRole("ws-visible", "alice", RoleViewer)
	store.SetProjectRole("ws-private", "bob", RoleOwner)
	r := mustResolver(t, store, "admin_only")
	ctx := context.Background()
	alice := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}

	cases := []struct {
		name string
		p    Principal
		req  string
		want bool
	}{
		{"member visible workspace may query", alice, "ws-visible", true},
		{"member invisible workspace must not query", alice, "ws-private", false},
		{"member unclaimed workspace must not query", alice, "ws-tui", false},
		{"member empty workspace must not issue unfiltered query", alice, "", false},
		{"admin may query private workspace", admin, "ws-private", true},
		{"admin may query unfiltered", admin, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := r.ShouldQueryUpstream(ctx, tc.p, tc.req)
			if err != nil {
				t.Fatalf("err=%v", err)
			}
			if got != tc.want {
				t.Fatalf("ShouldQueryUpstream=%v want %v", got, tc.want)
			}
		})
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.ShouldQueryUpstream(canceled, alice, "ws-visible"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ShouldQueryUpstream err=%v", err)
	}
}

func TestFilterSessionsForList(t *testing.T) {
	store := NewFakeACLStore()
	store.SetProjectRole("ws1", "alice", RoleViewer)
	store.SetProjectRole("ws1", "owner1", RoleOwner)
	store.SetProjectRole("ws2", "bob", RoleOwner)
	store.SetProjectRole("ws1", "bob", RoleViewer)
	store.SetSessionWorkspace("s1", "ws1")
	store.SetSessionWorkspace("s2", "ws1")
	store.SetSessionWorkspace("s3", "ws1")
	store.SetSessionWorkspace("s-private", "ws2")
	store.SetSessionWorkspace("s-tui", "ws-tui")
	store.SetSessionWorkspace("s-open", "ws1")
	// s2 has a custom members ACL that locks alice out.
	store.SetSessionACL("s2", "members", map[string]Role{"bob": RoleEditor})
	// s3 project owner is not in members: management only, not readable.
	store.SetSessionACL("s3", "members", map[string]Role{"owner1": RoleOwner})
	r := mustResolver(t, store, "admin_only")
	ctx := context.Background()
	alice := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	bob := Principal{UserID: "bob", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}

	sessions := []SessionSummary{
		{SessionID: "s1", WorkspaceID: "ws1"},
		{SessionID: "s2", WorkspaceID: "ws1"},
		{SessionID: "s3", WorkspaceID: "ws1"},
		{SessionID: "s-missing", WorkspaceID: "ws1"},
		{SessionID: "s-private", WorkspaceID: "ws2"},
		{SessionID: "s-tui", WorkspaceID: "ws-tui"},
		{SessionID: "s1", WorkspaceID: "ws2"},
	}

	t.Run("no workspace_id returns only visible items", func(t *testing.T) {
		got, err := r.FilterSessionsForList(ctx, alice, "", sessions)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		wantIDs := []string{"s1", "s-missing"}
		if len(got) != len(wantIDs) {
			t.Fatalf("got=%+v want ids=%v", got, wantIDs)
		}
		for i, id := range wantIDs {
			if got[i].SessionID != id || got[i].WorkspaceID != "ws1" {
				t.Fatalf("got=%+v want ids=%v", got, wantIDs)
			}
		}
	})

	t.Run("requested workspace invisible returns empty without error", func(t *testing.T) {
		got, err := r.FilterSessionsForList(ctx, alice, "ws2", sessions)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		if got == nil || len(got) != 0 {
			t.Fatalf("got=%+v want non-nil empty", got)
		}
	})

	t.Run("requested unclaimed workspace invisible returns empty", func(t *testing.T) {
		got, err := r.FilterSessionsForList(ctx, alice, "ws-tui", sessions)
		if err != nil || got == nil || len(got) != 0 {
			t.Fatalf("got=%+v err=%v want non-nil empty", got, err)
		}
	})

	t.Run("requested visible workspace filters by workspace and session acl", func(t *testing.T) {
		got, err := r.FilterSessionsForList(ctx, alice, "ws1", sessions)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		wantIDs := []string{"s1", "s-missing"}
		if len(got) != len(wantIDs) {
			t.Fatalf("got=%+v want ids=%v", got, wantIDs)
		}
		for i, id := range wantIDs {
			if got[i].SessionID != id {
				t.Fatalf("got=%+v want ids=%v", got, wantIDs)
			}
		}
	})

	t.Run("custom session member bob sees his session", func(t *testing.T) {
		got, err := r.FilterSessionsForList(ctx, bob, "ws1", sessions)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		wantIDs := []string{"s1", "s2", "s-missing"}
		if len(got) != len(wantIDs) {
			t.Fatalf("got=%+v want ids=%v", got, wantIDs)
		}
		for i, id := range wantIDs {
			if got[i].SessionID != id {
				t.Fatalf("got=%+v want ids=%v", got, wantIDs)
			}
		}
	})

	t.Run("admin sees every matching workspace session", func(t *testing.T) {
		got, err := r.FilterSessionsForList(ctx, admin, "ws1", sessions)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		wantIDs := []string{"s1", "s2", "s3", "s-missing"}
		if len(got) != len(wantIDs) {
			t.Fatalf("got=%+v want ids=%v", got, wantIDs)
		}
		for i, id := range wantIDs {
			if got[i].SessionID != id {
				t.Fatalf("got=%+v want ids=%v", got, wantIDs)
			}
		}
	})

	t.Run("empty sessions returns non-nil empty", func(t *testing.T) {
		got, err := r.FilterSessionsForList(ctx, alice, "ws1", nil)
		if err != nil || got == nil || len(got) != 0 {
			t.Fatalf("got=%+v err=%v want non-nil empty", got, err)
		}
	})

	t.Run("canceled context errors", func(t *testing.T) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := r.FilterSessionsForList(canceled, alice, "ws1", sessions); !errors.Is(err, context.Canceled) {
			t.Fatalf("err=%v want context.Canceled", err)
		}
	})
}

func TestShouldQueryAndFilterShortCircuitAgreement(t *testing.T) {
	store := NewFakeACLStore()
	store.SetProjectRole("ws1", "alice", RoleViewer)
	r := mustResolver(t, store, "admin_only")
	ctx := context.Background()
	alice := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	sessions := []SessionSummary{{SessionID: "s1", WorkspaceID: "ws1"}, {SessionID: "s2", WorkspaceID: "ws2"}}

	for _, ws := range []string{"ws1", "ws2", "ws-tui", ""} {
		query, err := r.ShouldQueryUpstream(ctx, alice, ws)
		if err != nil {
			t.Fatalf("ShouldQueryUpstream(%q) err=%v", ws, err)
		}
		got, err := r.FilterSessionsForList(ctx, alice, ws, sessions)
		if err != nil {
			t.Fatalf("FilterSessionsForList(%q) err=%v", ws, err)
		}
		if ws != "" && !query && len(got) != 0 {
			t.Fatalf("ws=%q short-circuit mismatch query=%v got=%+v", ws, query, got)
		}
		if ws == "ws1" && (!query || len(got) != 1) {
			t.Fatalf("ws=ws1 query=%v got=%+v", query, got)
		}
		if ws == "" && query {
			t.Fatalf("empty workspace must not query unfiltered upstream")
		}
	}
}

func TestValidateRoleChange(t *testing.T) {
	cases := []struct {
		name       string
		actorSys   SystemRole
		actorRole  Role
		ownerCount int
		targetCur  Role
		newRole    Role
		wantErr    error
	}{
		{"demote last owner blocked", SystemRoleAdmin, RoleOwner, 1, RoleOwner, RoleEditor, ErrLastOwner},
		{"remove last owner blocked", SystemRoleMember, RoleOwner, 1, RoleOwner, RoleNone, ErrLastOwner},
		{"admin also cannot orphan project", SystemRoleAdmin, RoleOwner, 0, RoleOwner, RoleViewer, ErrLastOwner},
		{"demote owner with another owner ok", SystemRoleMember, RoleOwner, 2, RoleOwner, RoleEditor, nil},
		{"remove owner with another owner ok", SystemRoleMember, RoleOwner, 2, RoleOwner, RoleNone, nil},
		{"demote editor ok", SystemRoleMember, RoleOwner, 1, RoleEditor, RoleViewer, nil},
		{"promote viewer ok", SystemRoleMember, RoleOwner, 1, RoleViewer, RoleEditor, nil},
		{"owner to owner no-op ok", SystemRoleMember, RoleOwner, 1, RoleOwner, RoleOwner, nil},
		{"invalid new role rejected", SystemRoleAdmin, RoleOwner, 3, RoleViewer, Role("god"), ErrInvalidRole},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRoleChange(tc.actorSys, tc.actorRole, tc.ownerCount, tc.targetCur, tc.newRole)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected err=%v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err=%v want %v", err, tc.wantErr)
			}
		})
	}
}

func TestFakeACLStoreCRUDAndConcurrency(t *testing.T) {
	store := NewFakeACLStore()
	ctx := context.Background()
	store.SetSessionWorkspace("s1", "ws1")
	store.SetProjectRole("ws1", "u1", RoleOwner)
	store.SetProjectRole("ws1", "u2", RoleOwner)
	store.SetProjectRole("ws1", "u3", RoleEditor)
	store.SetSessionACL("s1", "members", map[string]Role{"u3": RoleViewer})

	if ws, err := store.ResolveSessionWorkspace(ctx, "s1"); err != nil || ws != "ws1" {
		t.Fatalf("ResolveSessionWorkspace=%q err=%v", ws, err)
	}
	if _, err := store.ResolveSessionWorkspace(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing session err=%v want ErrNotFound", err)
	}
	if role, found, err := store.ProjectMembership(ctx, "ws1", "u3"); err != nil || !found || role != RoleEditor {
		t.Fatalf("ProjectMembership u3=%q found=%v err=%v", role, found, err)
	}
	if role, found, _ := store.ProjectMembership(ctx, "ws1", "nobody"); !found || role != RoleNone {
		t.Fatalf("claimed workspace non-member=%q found=%v want RoleNone,true", role, found)
	}
	if _, found, _ := store.ProjectMembership(ctx, "ws-missing", "u1"); found {
		t.Fatalf("unexpected membership for missing ws")
	}
	if mode, found, err := store.SessionACLMode(ctx, "s1"); err != nil || !found || mode != "members" {
		t.Fatalf("SessionACLMode=%q found=%v err=%v", mode, found, err)
	}
	if _, found, _ := store.SessionACLMode(ctx, "s-missing"); found {
		t.Fatalf("unexpected session acl for missing session")
	}
	if role, found, err := store.SessionMemberRole(ctx, "s1", "u3"); err != nil || !found || role != RoleViewer {
		t.Fatalf("SessionMemberRole=%q found=%v err=%v", role, found, err)
	}
	if _, found, _ := store.SessionMemberRole(ctx, "s1", "u1"); found {
		t.Fatalf("unexpected member role for u1")
	}
	count, err := store.ProjectOwnerCount(ctx, "ws1")
	if err != nil || count != 2 {
		t.Fatalf("ProjectOwnerCount=%d err=%v want 2", count, err)
	}
	store.RemoveProjectRole("ws1", "u2")
	count, _ = store.ProjectOwnerCount(ctx, "ws1")
	if count != 1 {
		t.Fatalf("ProjectOwnerCount after removal=%d want 1", count)
	}
	store.ClearSessionACL("s1")
	if _, found, _ := store.SessionACLMode(ctx, "s1"); found {
		t.Fatalf("session acl still present after clear")
	}
	// Mutating the map passed to SetSessionACL must not affect stored state.
	members := map[string]Role{"u9": RoleEditor}
	store.SetSessionACL("s2", "members", members)
	members["u9"] = RoleOwner
	if role, _, _ := store.SessionMemberRole(ctx, "s2", "u9"); role != RoleEditor {
		t.Fatalf("SetSessionACL did not copy members map: role=%q", role)
	}

	// Concurrency smoke test (run under -race).
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			store.SetProjectRole("ws1", "u-concurrent", RoleEditor)
			_, _, _ = store.ProjectMembership(ctx, "ws1", "u3")
			_, _, _ = store.SessionMemberRole(ctx, "s2", "u9")
			count, _ := store.ProjectOwnerCount(ctx, "ws1")
			if count < 1 {
				t.Errorf("ProjectOwnerCount=%d want >=1", count)
			}
		}(i)
	}
	wg.Wait()
}

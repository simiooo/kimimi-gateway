package selfupdate

import (
	"context"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"
)

type Controller struct {
	stateDir        string
	fallbackVersion string
	gh              GitHubAPI
	mu              sync.Mutex
	supervisedFn    func() bool
	goos            string
	goarch          string
}

func NewController(stateDir, currentVersion string, gh GitHubAPI) *Controller {
	if gh == nil {
		gh = NewGitHubAPI("", nil)
	}
	return &Controller{
		stateDir:        stateDir,
		fallbackVersion: normalizeVersion(currentVersion),
		gh:              gh,
		supervisedFn:    func() bool { return os.Getenv("KIMIMI_SUPERVISOR") == "1" },
		goos:            runtime.GOOS,
		goarch:          runtime.GOARCH,
	}
}

func (c *Controller) StateDir() string { return c.stateDir }

func (c *Controller) supervised() bool {
	if c.supervisedFn != nil {
		return c.supervisedFn()
	}
	return false
}

func (c *Controller) currentVersion() string {
	if v := readCurrentPointer(c.stateDir); validVersion(v) {
		return normalizeVersion(v)
	}
	return c.fallbackVersion
}

func (c *Controller) Status() StatusInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statusLocked()
}

func (c *Controller) statusLocked() StatusInfo {
	st := readStatusFile(c.stateDir)
	return StatusInfo{
		Supervised:     c.supervised(),
		CurrentVersion: c.currentVersion(),
		State:          st.State,
		FromVersion:    st.FromVersion,
		ToVersion:      st.ToVersion,
		Detail:         st.Detail,
		StartedAtMs:    st.StartedAtMs,
		UpdatedAtMs:    st.UpdatedAtMs,
	}
}

func (c *Controller) Check(ctx context.Context) (CheckResult, error) {
	cur := c.currentVersion()
	releases, err := c.gh.ListReleases(ctx)
	if err != nil {
		return CheckResult{}, &Error{HTTPStatus: 502, Code: 50001, Msg: "failed to query release server", Details: map[string]any{"reason": "RELEASE_QUERY_FAILED"}}
	}
	rel, latestVer := findReleaseForTarget(releases, "latest")
	if rel == nil || latestVer == "" {
		return CheckResult{}, &Error{HTTPStatus: 404, Code: 40400, Msg: "no published release found"}
	}
	asset := archiveAssetName(latestVer, c.goos, c.goarch)
	supported := false
	for _, a := range rel.Assets {
		if a.Name == asset {
			supported = true
			break
		}
	}
	return CheckResult{
		CurrentVersion:    cur,
		LatestVersion:     latestVer,
		UpdateAvailable:   CompareVersions(latestVer, cur) > 0,
		TagName:           rel.TagName,
		Prerelease:        rel.Prerelease,
		ReleaseURL:        rel.HTMLURL,
		PlatformSupported: supported,
	}, nil
}

func (c *Controller) Apply(target string) (StatusInfo, error) {
	t := strings.TrimSpace(target)
	if t == "" || strings.EqualFold(t, "latest") {
		t = "latest"
	} else if !validVersion(t) {
		return StatusInfo{}, errBadRequest("invalid target version")
	}
	if !c.supervised() {
		return StatusInfo{}, &Error{
			HTTPStatus: 409,
			Code:       40930,
			Msg:        "self-update requires supervised mode (start Gateway with 'kimimi-gateway supervise')",
			Details:    map[string]any{"reason": "SUPERVISOR_REQUIRED"},
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	cur := readStatusFile(c.stateDir)
	if isConflictBusy(cur, now) {
		return StatusInfo{}, &Error{HTTPStatus: 409, Code: 40901, Msg: "an update is already in progress"}
	}
	nonce := randomHex(12)
	req := updateRequest{
		TargetVersion: t,
		Nonce:         nonce,
		RequestedAtMs: now.UnixMilli(),
	}
	b, err := marshalJSON(req)
	if err != nil {
		return StatusInfo{}, err
	}
	if err := writeAtomic(requestFilePath(c.stateDir), b, 0o600); err != nil {
		return StatusInfo{}, err
	}
	if err := writeStatusFile(c.stateDir, persistedStatus{
		State:       StateQueued,
		FromVersion: c.currentVersion(),
		ToVersion:   strings.TrimPrefix(t, "v"),
		StartedAtMs: now.UnixMilli(),
		Nonce:       nonce,
	}); err != nil {
		return StatusInfo{}, err
	}
	return c.statusLocked(), nil
}

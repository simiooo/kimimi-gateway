package selfupdate

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	StateIdle       = "idle"
	StateQueued     = "queued"
	StateApplying   = "applying"
	StateSucceeded  = "succeeded"
	StateRolledBack = "rolled_back"
	StateFailed     = "failed"
)

var versionPattern = regexp.MustCompile(`^v?[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.-]+)?$`)

type Error struct {
	HTTPStatus int
	Code       int
	Msg        string
	Details    map[string]any
}

func (e *Error) Error() string { return e.Msg }

type StatusInfo struct {
	Supervised     bool   `json:"supervised"`
	CurrentVersion string `json:"current_version"`
	State          string `json:"state"`
	FromVersion    string `json:"from_version,omitempty"`
	ToVersion      string `json:"to_version,omitempty"`
	Detail         string `json:"detail,omitempty"`
	StartedAtMs    int64  `json:"started_at_ms,omitempty"`
	UpdatedAtMs    int64  `json:"updated_at_ms,omitempty"`
}

type persistedStatus struct {
	State       string `json:"state"`
	FromVersion string `json:"from_version,omitempty"`
	ToVersion   string `json:"to_version,omitempty"`
	Detail      string `json:"detail,omitempty"`
	StartedAtMs int64  `json:"started_at_ms,omitempty"`
	UpdatedAtMs int64  `json:"updated_at_ms,omitempty"`
	Nonce       string `json:"nonce,omitempty"`
}

type CheckResult struct {
	CurrentVersion    string `json:"current_version"`
	LatestVersion     string `json:"latest_version"`
	UpdateAvailable   bool   `json:"update_available"`
	TagName           string `json:"tag_name"`
	Prerelease        bool   `json:"prerelease"`
	ReleaseURL        string `json:"release_url"`
	PlatformSupported bool   `json:"platform_supported"`
}

type updateRequest struct {
	TargetVersion string `json:"target_version"`
	Nonce         string `json:"nonce"`
	RequestedAtMs int64  `json:"requested_at_ms"`
}

func normalizeVersion(v string) string {
	return strings.TrimPrefix(strings.TrimSpace(v), "v")
}

func validVersion(v string) bool {
	return versionPattern.MatchString(strings.TrimSpace(v))
}

type semParts struct {
	core [3]int
	pre  []string
	ok   bool
}

func parseSem(v string) semParts {
	s := normalizeVersion(v)
	if i := strings.IndexByte(s, '+'); i >= 0 {
		s = s[:i]
	}
	coreStr := s
	var pre []string
	if i := strings.IndexByte(s, '-'); i >= 0 {
		coreStr = s[:i]
		pre = strings.Split(s[i+1:], ".")
	}
	parts := strings.Split(coreStr, ".")
	out := semParts{pre: pre}
	for i := 0; i < len(parts) && i < 3; i++ {
		n, err := strconv.Atoi(parts[i])
		if err != nil || n < 0 {
			return semParts{}
		}
		out.core[i] = n
	}
	if len(parts) < 1 || len(parts) > 3 {
		return semParts{}
	}
	out.ok = true
	return out
}

// CompareVersions compares two semantic versions (with optional v prefix) per semver precedence.
func CompareVersions(a, b string) int {
	pa, pb := parseSem(a), parseSem(b)
	if !pa.ok || !pb.ok {
		return strings.Compare(normalizeVersion(a), normalizeVersion(b))
	}
	for i := 0; i < 3; i++ {
		if pa.core[i] != pb.core[i] {
			if pa.core[i] < pb.core[i] {
				return -1
			}
			return 1
		}
	}
	if len(pa.pre) == 0 && len(pb.pre) == 0 {
		return 0
	}
	if len(pa.pre) == 0 {
		return 1
	}
	if len(pb.pre) == 0 {
		return -1
	}
	for i := 0; i < len(pa.pre) && i < len(pb.pre); i++ {
		x, y := pa.pre[i], pb.pre[i]
		if x == y {
			continue
		}
		nx, ex := strconv.Atoi(x)
		ny, ey := strconv.Atoi(y)
		switch {
		case ex == nil && ey == nil:
			if nx < ny {
				return -1
			}
			return 1
		case ex == nil:
			return -1
		case ey == nil:
			return 1
		default:
			if strings.Compare(x, y) < 0 {
				return -1
			}
			return 1
		}
	}
	if len(pa.pre) < len(pb.pre) {
		return -1
	}
	if len(pa.pre) > len(pb.pre) {
		return 1
	}
	return 0
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func writeAtomic(path string, data []byte, perm os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp-" + randomHex(4)
	if err := os.WriteFile(tmp, data, perm); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func readCurrentPointer(stateDir string) string {
	raw, err := os.ReadFile(filepath.Join(stateDir, "current.txt"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

func writeCurrentPointer(stateDir, ver string) error {
	if !validVersion(ver) {
		return fmt.Errorf("selfupdate: invalid version %q", ver)
	}
	return writeAtomic(filepath.Join(stateDir, "current.txt"), []byte(normalizeVersion(ver)+"\n"), 0o600)
}

func writeStatusFile(stateDir string, st persistedStatus) error {
	st.UpdatedAtMs = time.Now().UnixMilli()
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(stateDir, "update-status.json"), b, 0o600)
}

func readStatusFile(stateDir string) persistedStatus {
	raw, err := os.ReadFile(filepath.Join(stateDir, "update-status.json"))
	if err != nil {
		return persistedStatus{State: StateIdle}
	}
	var st persistedStatus
	if err := json.Unmarshal(raw, &st); err != nil || st.State == "" {
		return persistedStatus{State: StateIdle}
	}
	return st
}

func errNotFound(msg string) error {
	return &Error{HTTPStatus: 404, Code: 40400, Msg: msg}
}

func errBadRequest(msg string) error {
	return &Error{HTTPStatus: 400, Code: 40001, Msg: msg}
}

func isConflictBusy(st persistedStatus, now time.Time) bool {
	if st.State != StateQueued && st.State != StateApplying {
		return false
	}
	age := now.UnixMilli() - st.UpdatedAtMs
	return age >= 0 && age < 15*time.Minute.Milliseconds()
}

var errPlatformUnsupported = errors.New("selfupdate: no release archive for this platform")

func requestFilePath(stateDir string) string {
	return filepath.Join(stateDir, "update-request.json")
}

func marshalJSON(v any) ([]byte, error) {
	return json.Marshal(v)
}

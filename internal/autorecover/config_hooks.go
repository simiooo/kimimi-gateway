package autorecover

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
)

const (
	// ManagedHooksBegin and ManagedHooksEnd delimit the Gateway-managed
	// config.toml hooks block.
	ManagedHooksBegin = "# >>> kimi-gateway managed hooks >>>"
	ManagedHooksEnd   = "# <<< kimi-gateway managed hooks <<<"
)

var managedHookEvents = []string{
	"PostToolBatch",
	"UserPromptSubmit",
	"SessionStart",
	"StopFailure",
}

// tomlQuote renders s as a TOML basic string with proper escaping. It never
// emits \x escapes (TOML only supports \uXXXX).
func tomlQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		default:
			if r < 0x20 || r == 0x7f {
				fmt.Fprintf(&b, `\u%04X`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// BuildManagedHooksBlock builds the marked TOML block containing exactly four
// [[hooks]] entries using only the strict HookDefSchema keys event, command
// and timeout (matcher omitted). timeout is 3 seconds.
func BuildManagedHooksBlock(command string) string {
	quoted := tomlQuote(command)
	var b strings.Builder
	b.WriteString(ManagedHooksBegin)
	b.WriteString("\n")
	for i, event := range managedHookEvents {
		if i > 0 {
			b.WriteString("\n")
		}
		b.WriteString("[[hooks]]\n")
		fmt.Fprintf(&b, "event = %s\n", tomlQuote(event))
		fmt.Fprintf(&b, "command = %s\n", quoted)
		b.WriteString("timeout = 3\n")
	}
	b.WriteString(ManagedHooksEnd)
	return b.String()
}

func validateManagedHooksBlock(block string) error {
	var parsed struct {
		Hooks []map[string]any `toml:"hooks"`
	}
	if err := toml.Unmarshal([]byte(block), &parsed); err != nil {
		return fmt.Errorf("autorecover: parse managed hooks block: %w", err)
	}
	if len(parsed.Hooks) != len(managedHookEvents) {
		return fmt.Errorf("autorecover: managed hooks block has %d hooks, want %d", len(parsed.Hooks), len(managedHookEvents))
	}
	allowedKeys := map[string]bool{
		"event":   true,
		"matcher": true,
		"command": true,
		"timeout": true,
	}
	for i, entry := range parsed.Hooks {
		if len(entry) != 3 {
			return fmt.Errorf("autorecover: managed hook %d has %d keys, want 3 (event/command/timeout only)", i, len(entry))
		}
		for k := range entry {
			if !allowedKeys[k] {
				return fmt.Errorf("autorecover: managed hook %d has disallowed key %q", i, k)
			}
		}
		ev, ok := entry["event"].(string)
		if !ok || ev != managedHookEvents[i] {
			return fmt.Errorf("autorecover: managed hook %d event = %v, want %s", i, entry["event"], managedHookEvents[i])
		}
		cmd, ok := entry["command"].(string)
		if !ok || strings.TrimSpace(cmd) == "" {
			return fmt.Errorf("autorecover: managed hook %d command missing", i)
		}
		if _, hasMatcher := entry["matcher"]; hasMatcher {
			return fmt.Errorf("autorecover: managed hook %d unexpectedly sets matcher", i)
		}
		tv, ok := entry["timeout"]
		if !ok {
			return fmt.Errorf("autorecover: managed hook %d missing timeout", i)
		}
		if !isTOMLIntEqual(tv, 3) {
			return fmt.Errorf("autorecover: managed hook %d timeout = %v (%T), want integer 3", i, tv, tv)
		}
	}
	return nil
}

func isTOMLIntEqual(v any, want int64) bool {
	switch n := v.(type) {
	case int64:
		return n == want
	case int:
		return int64(n) == want
	case int32:
		return int64(n) == want
	case uint64:
		return int64(n) == want
	default:
		return false
	}
}

func validateWholeTOML(data []byte) error {
	var parsed map[string]any
	if err := toml.Unmarshal(data, &parsed); err != nil {
		return fmt.Errorf("autorecover: config.toml is not valid TOML: %w", err)
	}
	return nil
}

func findManagedBlock(data []byte) (begin, end int, exists bool, err error) {
	bIdx := bytes.Index(data, []byte(ManagedHooksBegin))
	eIdx := bytes.Index(data, []byte(ManagedHooksEnd))
	switch {
	case bIdx < 0 && eIdx < 0:
		return -1, -1, false, nil
	case bIdx < 0:
		return -1, -1, false, errors.New("autorecover: found managed hooks end marker without begin marker")
	case eIdx < 0:
		return -1, -1, false, errors.New("autorecover: found managed hooks begin marker without end marker")
	}
	eIdx = bytes.Index(data[bIdx:], []byte(ManagedHooksEnd))
	if eIdx < 0 {
		return -1, -1, false, errors.New("autorecover: found managed hooks begin marker without end marker")
	}
	eIdx += bIdx
	if nextBegin := bytes.Index(data[eIdx+len(ManagedHooksEnd):], []byte(ManagedHooksBegin)); nextBegin >= 0 {
		return -1, -1, false, errors.New("autorecover: found duplicate managed hooks begin marker")
	}
	if nextEnd := bytes.Index(data[eIdx+len(ManagedHooksEnd):], []byte(ManagedHooksEnd)); nextEnd >= 0 {
		return -1, -1, false, errors.New("autorecover: found duplicate managed hooks end marker")
	}
	return bIdx, eIdx, true, nil
}

func writeBackup(configPath string, data []byte, mode os.FileMode) error {
	backupPath := fmt.Sprintf("%s.kimi-gw.bak-%s", configPath, time.Now().Format("20060102150405"))
	if err := os.WriteFile(backupPath, data, mode.Perm()); err != nil {
		return fmt.Errorf("autorecover: write backup %s: %w", backupPath, err)
	}
	pruneBackups(configPath, 5)
	return nil
}

func pruneBackups(configPath string, keep int) {
	matches, err := filepath.Glob(configPath + ".kimi-gw.bak-*")
	if err != nil || len(matches) <= keep {
		return
	}
	sort.Strings(matches)
	for _, p := range matches[:len(matches)-keep] {
		_ = os.Remove(p)
	}
}

func atomicWriteFile(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("autorecover: create config dir: %w", err)
	}
	if mode == 0 {
		mode = 0o644
	}
	tmp, err := os.CreateTemp(dir, ".kimi-gw-config-*.tmp")
	if err != nil {
		return fmt.Errorf("autorecover: create temp config: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(mode.Perm()); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("autorecover: chmod temp config: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("autorecover: write temp config: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("autorecover: sync temp config: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("autorecover: close temp config: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("autorecover: rename temp config: %w", err)
	}
	cleanup = false
	return nil
}

// InstallManagedHooks appends or replaces the marked Gateway hooks block in
// configPath. It preserves every byte outside the managed region, validates
// the resulting TOML before writing, backs up an existing file as
// "<configPath>.kimi-gw.bak-<yyyymmddHHMMSS>" and atomically renames a temp
// file in the same directory. Repeating with the same command is idempotent
// (changed == false, file bytes unchanged).
func InstallManagedHooks(configPath string, hookCommand string) (changed bool, err error) {
	if strings.TrimSpace(configPath) == "" {
		return false, errors.New("autorecover: install hooks requires config path")
	}
	if strings.TrimSpace(hookCommand) == "" {
		return false, errors.New("autorecover: install hooks requires non-empty hook command")
	}
	block := BuildManagedHooksBlock(hookCommand)
	if err := validateManagedHooksBlock(block); err != nil {
		return false, err
	}

	original := []byte{}
	mode := os.FileMode(0o644)
	fileExists := false
	if info, statErr := os.Stat(configPath); statErr == nil {
		if info.IsDir() {
			return false, fmt.Errorf("autorecover: config path %s is a directory", configPath)
		}
		fileExists = true
		mode = info.Mode().Perm()
		original, err = os.ReadFile(configPath)
		if err != nil {
			return false, fmt.Errorf("autorecover: read config: %w", err)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return false, fmt.Errorf("autorecover: stat config: %w", statErr)
	}

	begin, end, exists, findErr := findManagedBlock(original)
	if findErr != nil {
		return false, findErr
	}
	var out []byte
	if exists {
		var buf bytes.Buffer
		buf.Write(original[:begin])
		buf.WriteString(block)
		buf.Write(original[end+len(ManagedHooksEnd):])
		out = buf.Bytes()
	} else {
		if len(original) == 0 {
			out = []byte(block + "\n")
		} else {
			var buf bytes.Buffer
			buf.Write(original)
			buf.WriteString("\n\n")
			buf.WriteString(block)
			buf.WriteString("\n")
			out = buf.Bytes()
		}
	}

	if bytes.Equal(out, original) {
		return false, nil
	}
	if err := validateWholeTOML(out); err != nil {
		return false, err
	}
	if err := validateManagedHooksBlock(block); err != nil {
		return false, err
	}
	// Validate the managed region as it will appear in the final file.
	if exists {
		if err := validateManagedHooksBlock(string(out[begin : begin+len(block)])); err != nil {
			return false, err
		}
	}
	if fileExists {
		if err := writeBackup(configPath, original, mode); err != nil {
			return false, err
		}
	}
	if err := atomicWriteFile(configPath, out, mode); err != nil {
		return false, err
	}
	return true, nil
}

// UninstallManagedHooks removes the marked managed region and its install
// separator, restoring the user's original bytes exactly. It is idempotent
// (changed == false when no managed block exists).
func UninstallManagedHooks(configPath string) (changed bool, err error) {
	if strings.TrimSpace(configPath) == "" {
		return false, errors.New("autorecover: uninstall hooks requires config path")
	}
	info, statErr := os.Stat(configPath)
	if errors.Is(statErr, os.ErrNotExist) {
		return false, nil
	}
	if statErr != nil {
		return false, fmt.Errorf("autorecover: stat config: %w", statErr)
	}
	original, err := os.ReadFile(configPath)
	if err != nil {
		return false, fmt.Errorf("autorecover: read config: %w", err)
	}
	begin, end, exists, findErr := findManagedBlock(original)
	if findErr != nil {
		return false, findErr
	}
	if !exists {
		return false, nil
	}
	removeEnd := end + len(ManagedHooksEnd)
	if removeEnd < len(original) && original[removeEnd] == '\n' {
		removeEnd++
	}
	prefix := original[:begin]
	// InstallManagedHooks always prepends "\n\n" before the block when the
	// file was non-empty; remove exactly those two separator newlines.
	if strings.HasSuffix(string(prefix), "\n\n") {
		prefix = prefix[:len(prefix)-2]
	}
	out := make([]byte, 0, len(prefix)+len(original)-removeEnd)
	out = append(out, prefix...)
	out = append(out, original[removeEnd:]...)
	if err := validateWholeTOML(out); err != nil {
		return false, err
	}
	if err := writeBackup(configPath, original, info.Mode().Perm()); err != nil {
		return false, err
	}
	if err := atomicWriteFile(configPath, out, info.Mode().Perm()); err != nil {
		return false, err
	}
	return true, nil
}

// QuoteHookCommand builds a TOML-safe command string for BuildManagedHooksBlock
// when hookCommand needs no extra arguments (convenience for tests).
func QuoteHookCommand(command string) string {
	return strconv.Quote(command)
}

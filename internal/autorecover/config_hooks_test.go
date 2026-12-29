package autorecover

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"
)

func assertPythonTomllib(t *testing.T, path string) {
	t.Helper()
	cmd := exec.Command("python3", "-c", "import tomllib,sys; tomllib.load(open(sys.argv[1],'rb'))", path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("python3 tomllib rejected %s: %v\n%s", path, err, string(out))
	}
}

func parseHooks(t *testing.T, data []byte) []map[string]any {
	t.Helper()
	var parsed struct {
		Hooks []map[string]any `toml:"hooks"`
	}
	require.NoError(t, toml.Unmarshal(data, &parsed))
	return parsed.Hooks
}

func TestBuildManagedHooksBlockStrictKeys(t *testing.T) {
	cmd := "/usr/local/bin/kimi-gateway hook-relay --data-dir /var/lib/kimi"
	block := BuildManagedHooksBlock(cmd)
	require.True(t, strings.HasPrefix(block, ManagedHooksBegin))
	require.True(t, strings.HasSuffix(block, ManagedHooksEnd))
	require.NotContains(t, block, "matcher")

	hooks := parseHooks(t, []byte(block))
	require.Len(t, hooks, 4)
	wantEvents := []string{"PostToolBatch", "UserPromptSubmit", "SessionStart", "StopFailure"}
	allowed := map[string]bool{"event": true, "matcher": true, "command": true, "timeout": true}
	for i, h := range hooks {
		require.Len(t, h, 3, "hook %d must have only event/command/timeout", i)
		for k := range h {
			require.Truef(t, allowed[k], "hook %d key %q", i, k)
			require.NotEqual(t, "matcher", k)
		}
		require.Equal(t, wantEvents[i], h["event"])
		require.Equal(t, cmd, h["command"])
		require.True(t, isTOMLIntEqual(h["timeout"], 3), "timeout must be integer 3, got %T %v", h["timeout"], h["timeout"])
	}
	require.NoError(t, validateManagedHooksBlock(block))
}

func TestBuildManagedHooksBlockEscapingRoundTrip(t *testing.T) {
	commands := []string{
		`/opt/My Apps/kimi-gateway hook-relay --data-dir "/tmp/a \"quoted\" dir\\x"`,
		`C:\Users\test\kimi-gateway.exe hook-relay --data-dir "C:\Users\test\.kimi"`,
		`/usr/local/bin/kimi-gateway hook-relay --label "中文 路径"`,
	}
	for _, cmd := range commands {
		block := BuildManagedHooksBlock(cmd)
		var parsed map[string]any
		require.NoError(t, toml.Unmarshal([]byte(block), &parsed))
		hooks := parseHooks(t, []byte(block))
		require.Len(t, hooks, 4)
		for _, h := range hooks {
			require.Equal(t, cmd, h["command"])
		}
		require.NoError(t, validateManagedHooksBlock(block))
	}
}

func TestInstallManagedHooksFreshFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	hookCmd := "/usr/local/bin/kimi-gateway hook-relay"

	changed, err := InstallManagedHooks(path, hookCmd)
	require.NoError(t, err)
	require.True(t, changed)

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o644), info.Mode().Perm())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, validateWholeTOML(data))
	assertPythonTomllib(t, path)
	hooks := parseHooks(t, data)
	require.Len(t, hooks, 4)
	for _, h := range hooks {
		require.Len(t, h, 3)
		require.Equal(t, hookCmd, h["command"])
		require.True(t, isTOMLIntEqual(h["timeout"], 3))
	}

	// Second install is idempotent and byte-identical.
	changed, err = InstallManagedHooks(path, hookCmd)
	require.NoError(t, err)
	require.False(t, changed)
	data2, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, data, data2)
}

func TestInstallManagedHooksPreservesUserConfigDualParser(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	original := []byte("# 用户中文注释：保留我\n" +
		"# another comment\n" +
		"[providers.Alibaba]\n" +
		"api_key = \"dummy-not-real\"\n" +
		"base_url = \"https://example.invalid\"\n" +
		"\n" +
		"# user hook outside managed block\n" +
		"[[hooks]]\n" +
		"event = \"PreToolUse\"\n" +
		"matcher = \"Bash\"\n" +
		"command = \"/usr/local/bin/user-hook --flag 'value'\"\n" +
		"timeout = 5\n")
	require.NoError(t, os.WriteFile(path, original, 0o640))
	hookCmd := "/usr/local/bin/kimi-gateway hook-relay --data-dir '/var/lib/kimi gw'"

	changed, err := InstallManagedHooks(path, hookCmd)
	require.NoError(t, err)
	require.True(t, changed)

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), info.Mode().Perm(), "original file mode preserved")

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(data, original), "all original bytes preserved before the appended block")
	require.NoError(t, validateWholeTOML(data))
	assertPythonTomllib(t, path)

	hooks := parseHooks(t, data)
	require.Len(t, hooks, 5)
	require.Equal(t, "PreToolUse", hooks[0]["event"])
	require.Equal(t, "Bash", hooks[0]["matcher"])
	require.Equal(t, "/usr/local/bin/user-hook --flag 'value'", hooks[0]["command"])
	require.True(t, isTOMLIntEqual(hooks[0]["timeout"], 5))
	wantEvents := []string{"PostToolBatch", "UserPromptSubmit", "SessionStart", "StopFailure"}
	for i := 1; i < 5; i++ {
		require.Equal(t, wantEvents[i-1], hooks[i]["event"])
		require.Equal(t, hookCmd, hooks[i]["command"])
		require.True(t, isTOMLIntEqual(hooks[i]["timeout"], 3))
		require.Len(t, hooks[i], 3)
	}

	// Raw text still contains the original comments.
	require.Contains(t, string(data), "# 用户中文注释：保留我")
	require.Contains(t, string(data), "[providers.Alibaba]")
	require.Contains(t, string(data), "dummy-not-real")

	// A timestamped backup of the original exists with identical bytes.
	backups, err := filepath.Glob(path + ".kimi-gw.bak-*")
	require.NoError(t, err)
	require.NotEmpty(t, backups)
	backupData, err := os.ReadFile(backups[0])
	require.NoError(t, err)
	require.Equal(t, original, backupData)

	// Second install: changed=false, bytes identical.
	changed, err = InstallManagedHooks(path, hookCmd)
	require.NoError(t, err)
	require.False(t, changed)
	data2, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, data, data2)

	// Uninstall restores the original bytes exactly.
	changed, err = UninstallManagedHooks(path)
	require.NoError(t, err)
	require.True(t, changed)
	restored, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, restored)
	info, err = os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), info.Mode().Perm())
	assertPythonTomllib(t, path)

	// Second uninstall is idempotent.
	changed, err = UninstallManagedHooks(path)
	require.NoError(t, err)
	require.False(t, changed)
	restored2, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, restored2)
}

func TestInstallUninstallExactRestoreVariants(t *testing.T) {
	variants := map[string][]byte{
		"empty":                {},
		"no-trailing-newline":  []byte("key = \"value\""),
		"trailing-newline":     []byte("key = \"value\"\n"),
		"trailing-two-newline": []byte("key = \"value\"\n\n"),
		"comment-tail":         []byte("# only a comment\n# second line"),
	}
	for name, original := range variants {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.toml")
			require.NoError(t, os.WriteFile(path, original, 0o644))
			changed, err := InstallManagedHooks(path, "/usr/local/bin/kimi-gateway hook-relay")
			require.NoError(t, err)
			require.True(t, changed)
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NoError(t, validateWholeTOML(data))
			require.Contains(t, string(data), ManagedHooksBegin)
			if len(original) > 0 {
				require.Contains(t, string(data), ManagedHooksEnd)
			}
			changed, err = UninstallManagedHooks(path)
			require.NoError(t, err)
			require.True(t, changed)
			restored, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, original, restored, "restored bytes must match original exactly")
		})
	}
}

func TestInstallManagedHooksReplacesExistingBlock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	original := []byte("# user comment\n[[hooks]]\nevent = \"PreToolUse\"\ncommand = \"/bin/user\"\ntimeout = 5\n")
	require.NoError(t, os.WriteFile(path, original, 0o644))

	cmd1 := "/usr/local/bin/kimi-gateway hook-relay --data-dir /var/lib/kimi"
	changed, err := InstallManagedHooks(path, cmd1)
	require.NoError(t, err)
	require.True(t, changed)
	data1, err := os.ReadFile(path)
	require.NoError(t, err)

	cmd2 := "/opt/kimi-gateway hook-relay --data-dir /srv/kimi"
	changed, err = InstallManagedHooks(path, cmd2)
	require.NoError(t, err)
	require.True(t, changed)
	data2, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NotEqual(t, data1, data2)
	require.Equal(t, 1, strings.Count(string(data2), ManagedHooksBegin))
	require.Equal(t, 1, strings.Count(string(data2), ManagedHooksEnd))
	require.Contains(t, string(data2), cmd2)
	require.NotContains(t, string(data2), cmd1)
	assertPythonTomllib(t, path)
	hooks := parseHooks(t, data2)
	require.Len(t, hooks, 5)
	require.Equal(t, "PreToolUse", hooks[0]["event"])
	for _, h := range hooks[1:] {
		require.Equal(t, cmd2, h["command"])
	}

	// Uninstall returns to the original user config exactly.
	changed, err = UninstallManagedHooks(path)
	require.NoError(t, err)
	require.True(t, changed)
	restored, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, restored)
}

func TestUninstallManagedHooksNoBlockIdempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	original := []byte("# plain config\nkey = 1\n")
	require.NoError(t, os.WriteFile(path, original, 0o644))
	changed, err := UninstallManagedHooks(path)
	require.NoError(t, err)
	require.False(t, changed)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, data)

	missing := filepath.Join(dir, "does-not-exist.toml")
	changed, err = UninstallManagedHooks(missing)
	require.NoError(t, err)
	require.False(t, changed)
}

func TestInstallManagedHooksInvalidOriginalTOMLUnchanged(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	broken := []byte("[providers.Alibaba\napi_key = \"x\"\n")
	require.NoError(t, os.WriteFile(path, broken, 0o644))

	changed, err := InstallManagedHooks(path, "/usr/local/bin/kimi-gateway hook-relay")
	require.Error(t, err)
	require.Contains(t, err.Error(), "not valid TOML")
	require.False(t, changed)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, broken, after, "original bytes must be untouched on validation failure")
	backups, err := filepath.Glob(path + ".kimi-gw.bak-*")
	require.NoError(t, err)
	require.Empty(t, backups, "no backup should be written when validation fails")
}

func TestInstallManagedHooksHalfMarkerErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	cases := []struct {
		name    string
		content string
	}{
		{"begin-only", "key = 1\n" + ManagedHooksBegin + "\n[[hooks]]\n"},
		{"end-only", "key = 1\n" + ManagedHooksEnd + "\n"},
		{"duplicate-begin", ManagedHooksBegin + "\nevent = \"x\"\n" + ManagedHooksEnd + "\n" + ManagedHooksBegin + "\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o644))
			changed, err := InstallManagedHooks(path, "/usr/local/bin/kimi-gateway hook-relay")
			require.Error(t, err)
			require.False(t, changed)
			after, readErr := os.ReadFile(path)
			require.NoError(t, readErr)
			require.Equal(t, tc.content, string(after))
		})
	}
}

func TestUninstallManagedHooksHalfMarkerErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	content := "key = 1\n" + ManagedHooksBegin + "\n[[hooks]]\n"
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	changed, err := UninstallManagedHooks(path)
	require.Error(t, err)
	require.False(t, changed)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, content, string(after))
}

func TestWriteBackupPrunesOldBackups(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(configPath, []byte("key = 1\n"), 0o644))
	for i := 0; i < 7; i++ {
		name := filepath.Join(dir, "config.toml.kimi-gw.bak-2020010100000"+string(rune('0'+i)))
		require.NoError(t, os.WriteFile(name, []byte("old"), 0o644))
	}
	require.NoError(t, writeBackup(configPath, []byte("key = 1\n"), 0o644))
	backups, err := filepath.Glob(configPath + ".kimi-gw.bak-*")
	require.NoError(t, err)
	require.LessOrEqual(t, len(backups), 5)
	require.NotEmpty(t, backups)
}

func TestValidateManagedHooksBlockRejectsBadEntries(t *testing.T) {
	// Extra key rejected.
	extraKey := ManagedHooksBegin + "\n[[hooks]]\nevent = \"PostToolBatch\"\ncommand = \"/bin/x\"\ntimeout = 3\nextra = 1\n" + ManagedHooksEnd
	require.Error(t, validateManagedHooksBlock(extraKey))

	// Wrong timeout type/value rejected.
	wrongTimeout := ManagedHooksBegin + "\n[[hooks]]\nevent = \"PostToolBatch\"\ncommand = \"/bin/x\"\ntimeout = \"3\"\n" + ManagedHooksEnd
	require.Error(t, validateManagedHooksBlock(wrongTimeout))

	// Missing events rejected.
	require.Error(t, validateManagedHooksBlock(ManagedHooksBegin+"\n"+ManagedHooksEnd))
}

func TestValidateWholeTOMLRejectsBadInput(t *testing.T) {
	require.Error(t, validateWholeTOML([]byte("not = [valid")))
	require.NoError(t, validateWholeTOML([]byte("a = 1\n")))
}

func TestTomlQuoteEscapes(t *testing.T) {
	cases := map[string]string{
		"simple":     `"simple"`,
		`a"b`:        `"a\"b"`,
		`a\b`:        `"a\\b"`,
		"line\nnext": `"line\nnext"`,
		"tab\there":  `"tab\there"`,
	}
	for in, want := range cases {
		require.Equal(t, want, tomlQuote(in))
		var parsed map[string]string
		require.NoError(t, toml.Unmarshal([]byte("v = "+tomlQuote(in)+"\n"), &parsed))
		require.Equal(t, in, parsed["v"])
	}
}

func TestQuoteHookCommandHelper(t *testing.T) {
	require.Equal(t, `"/usr/local/bin/hook-relay"`, QuoteHookCommand("/usr/local/bin/hook-relay"))
}

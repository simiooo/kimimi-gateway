package preview

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testSignerKey() []byte {
	return []byte("0123456789abcdef0123456789abcdef")
}

func TestTicketSignVerifyRoundTrip(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	token, claims, err := signer.Issue("/srv/projects/a/readme.md", 1234, 1700000000123, "u1", now)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if claims.Version != 1 || claims.RealPath != "/srv/projects/a/readme.md" || claims.Size != 1234 ||
		claims.MtimeMs != 1700000000123 || claims.Scope != "preview_read" || claims.UserID != "u1" {
		t.Fatalf("unexpected claims: %+v", claims)
	}
	if claims.ExpiresAtMs != now.Add(5*time.Minute).UnixMilli() {
		t.Fatalf("exp=%d want %d", claims.ExpiresAtMs, now.Add(5*time.Minute).UnixMilli())
	}
	got, terr := signer.Verify(token, now.Add(time.Second))
	if terr != nil {
		t.Fatalf("Verify: %v", terr)
	}
	if *got != claims {
		t.Fatalf("claims mismatch: got %+v want %+v", *got, claims)
	}
}

func TestTicketVerifyBoundaryNotExpired(t *testing.T) {
	signer := NewTicketSignerWithTTL(testSignerKey(), time.Minute)
	now := time.Unix(1700000000, 0)
	token, claims, err := signer.Issue("/a.md", 1, 1, "u1", now)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	justBefore := time.UnixMilli(claims.ExpiresAtMs - 1)
	if _, terr := signer.Verify(token, justBefore); terr != nil {
		t.Fatalf("ticket should be valid 1ms before expiry: %v", terr)
	}
	atExpiry := time.UnixMilli(claims.ExpiresAtMs)
	_, terr := signer.Verify(token, atExpiry)
	if terr == nil || !errors.Is(terr, ErrTicketExpired) {
		t.Fatalf("expected ErrTicketExpired at expiry boundary, got %v", terr)
	}
	if terr.Reason != "ticket_expired" {
		t.Fatalf("reason=%q want ticket_expired", terr.Reason)
	}
}

func TestTicketTamperedPayloadRejected(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	token, _, err := signer.Issue("/a.md", 1, 1, "u1", now)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	parts := strings.Split(token, ".")
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	var raw map[string]any
	if err := json.Unmarshal(payload, &raw); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	raw["rp"] = "/etc/passwd"
	modified, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	tampered := base64.RawURLEncoding.EncodeToString(modified) + "." + parts[1]
	_, terr := signer.Verify(tampered, now)
	if terr == nil || !errors.Is(terr, ErrTicketInvalid) {
		t.Fatalf("tampered payload should be invalid, got %v", terr)
	}
	if terr.Reason != "ticket_invalid" {
		t.Fatalf("reason=%q", terr.Reason)
	}
}

func TestTicketTamperedSingleCharRejected(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	token, _, err := signer.Issue("/a.md", 1, 1, "u1", now)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	idx := strings.Index(token, ".")
	if idx < 1 {
		t.Fatalf("malformed token")
	}
	repl := byte('A')
	if token[idx-1] == 'A' {
		repl = 'B'
	}
	flipped := token[:idx-1] + string(repl) + token[idx:]
	if _, terr := signer.Verify(flipped, now); terr == nil || !errors.Is(terr, ErrTicketInvalid) {
		t.Fatalf("single-char payload change must fail verification, got %v", terr)
	}
}

func TestTicketTamperedSignatureRejected(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	token, _, _ := signer.Issue("/a.md", 1, 1, "u1", now)
	parts := strings.Split(token, ".")
	sig, _ := base64.RawURLEncoding.DecodeString(parts[1])
	sig[0] ^= 0x01
	flipped := parts[0] + "." + base64.RawURLEncoding.EncodeToString(sig)
	if _, terr := signer.Verify(flipped, now); terr == nil || !errors.Is(terr, ErrTicketInvalid) {
		t.Fatalf("flipped signature should be invalid, got %v", terr)
	}
}

func TestTicketWrongScopeOrVersionRejected(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	base := TicketClaims{
		Version:     1,
		RealPath:    "/a.md",
		Size:        1,
		MtimeMs:     1,
		Scope:       "preview_read",
		UserID:      "u1",
		ExpiresAtMs: now.Add(time.Minute).UnixMilli(),
		Nonce:       "nonce",
	}
	badScope := base
	badScope.Scope = "preview_write"
	token, err := signer.signClaims(badScope)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	if _, terr := signer.Verify(token, now); terr == nil || !errors.Is(terr, ErrTicketInvalid) {
		t.Fatalf("wrong scope should be invalid, got %v", terr)
	}
	badVersion := base
	badVersion.Version = 2
	token, _ = signer.signClaims(badVersion)
	if _, terr := signer.Verify(token, now); terr == nil || !errors.Is(terr, ErrTicketInvalid) {
		t.Fatalf("wrong version should be invalid, got %v", terr)
	}
	good, _ := signer.signClaims(base)
	if _, terr := signer.Verify(good, now); terr != nil {
		t.Fatalf("baseline claims should verify: %v", terr)
	}
}

func TestTicketDifferentKeyRejected(t *testing.T) {
	a := NewTicketSigner([]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))
	b := NewTicketSigner([]byte("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"))
	now := time.Unix(1700000000, 0)
	token, _, err := a.Issue("/a.md", 1, 1, "u1", now)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, terr := b.Verify(token, now); terr == nil || !errors.Is(terr, ErrTicketInvalid) {
		t.Fatalf("different key must reject ticket, got %v", terr)
	}
}

func TestTicketMalformedTokensRejected(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	for _, token := range []string{"", "abc", "a.b.c", ".sig", "payload.", "!!!.@@@"} {
		_, terr := signer.Verify(token, now)
		if terr == nil || !errors.Is(terr, ErrTicketInvalid) {
			t.Fatalf("token=%q expected invalid, got %v", token, terr)
		}
	}
	empty := NewTicketSigner(nil)
	if _, _, err := empty.Issue("/a.md", 1, 1, "u1", now); err == nil {
		t.Fatalf("Issue with empty key must fail")
	}
	if _, terr := empty.Verify("x.y", now); terr == nil || !errors.Is(terr, ErrTicketInvalid) {
		t.Fatalf("Verify with empty key must fail")
	}
}

func TestTicketTTLDefaultsAndOverride(t *testing.T) {
	if got := NewTicketSigner(testSignerKey()).TTL(); got != 5*time.Minute {
		t.Fatalf("default TTL=%v want 5m", got)
	}
	if got := NewTicketSignerWithTTL(testSignerKey(), 2*time.Second).TTL(); got != 2*time.Second {
		t.Fatalf("custom TTL=%v", got)
	}
	if got := NewTicketSignerWithTTL(testSignerKey(), 0).TTL(); got != DefaultTicketTTL {
		t.Fatalf("zero TTL should default, got %v", got)
	}
	var nilSigner *TicketSigner
	if got := nilSigner.TTL(); got != DefaultTicketTTL {
		t.Fatalf("nil TTL=%v", got)
	}
}

func TestTicketTokenIsURLSafeUnpadded(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	token, _, err := signer.Issue("/projects/中文目录/文档.md", 99, 123, "user-123", now)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if strings.Contains(token, "=") {
		t.Fatalf("token must not contain padding: %q", token)
	}
	if strings.Count(token, ".") != 1 {
		t.Fatalf("token must have exactly one dot separator: %q", token)
	}
	for _, r := range token {
		ok := (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.'
		if !ok {
			t.Fatalf("token contains non-URL-safe char %q: %q", r, token)
		}
	}
}

func TestTicketNonceRandomPerIssue(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	t1, c1, _ := signer.Issue("/a.md", 1, 1, "u1", now)
	t2, c2, _ := signer.Issue("/a.md", 1, 1, "u1", now)
	if t1 == t2 || c1.Nonce == c2.Nonce {
		t.Fatalf("tickets/nonces should be unique")
	}
	if len(c1.Nonce) != base64.RawURLEncoding.EncodedLen(nonceSize) {
		t.Fatalf("nonce length=%d", len(c1.Nonce))
	}
}

func TestTicketBindsRealPath(t *testing.T) {
	signer := NewTicketSigner(testSignerKey())
	now := time.Unix(1700000000, 0)
	token, _, _ := signer.Issue("/root/a.md", 10, 20, "u1", now)
	claims, terr := signer.Verify(token, now)
	if terr != nil {
		t.Fatalf("Verify: %v", terr)
	}
	if claims.RealPath != "/root/a.md" {
		t.Fatalf("rp=%q", claims.RealPath)
	}
}

func TestLoadOrCreateSecretKeyPermissionsAndReload(t *testing.T) {
	dataDir := t.TempDir()
	key1, err := LoadOrCreateSecretKey(dataDir)
	if err != nil {
		t.Fatalf("first load: %v", err)
	}
	if len(key1) != secretKeySize {
		t.Fatalf("key length=%d want %d", len(key1), secretKeySize)
	}
	info, err := os.Stat(filepath.Join(dataDir, secretFileName))
	if err != nil {
		t.Fatalf("stat secret: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("secret mode=%o want 600", perm)
	}
	key2, err := LoadOrCreateSecretKey(dataDir)
	if err != nil {
		t.Fatalf("second load: %v", err)
	}
	if string(key1) != string(key2) {
		t.Fatalf("reloaded key differs")
	}
	// Ticket issued before "restart" remains valid with reloaded key.
	now := time.Unix(1700000000, 0)
	signer1 := NewTicketSigner(key1)
	token, _, _ := signer1.Issue("/a.md", 1, 1, "u1", now)
	signer2 := NewTicketSigner(key2)
	if _, terr := signer2.Verify(token, now.Add(time.Minute)); terr != nil {
		t.Fatalf("ticket should survive reload: %v", terr)
	}
}

func TestLoadOrCreateSecretKeyBadExistingLength(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, secretFileName), []byte("short"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := LoadOrCreateSecretKey(dataDir); err == nil {
		t.Fatalf("expected error for invalid secret length")
	}
}

func TestLoadOrCreateSecretKeyEmptyDirRejected(t *testing.T) {
	if _, err := LoadOrCreateSecretKey(""); err == nil {
		t.Fatalf("empty dataDir must be rejected")
	}
}

func TestTicketErrorUnwrap(t *testing.T) {
	err := &TicketError{Kind: ErrTicketExpired, Reason: "ticket_expired"}
	if !errors.Is(err, ErrTicketExpired) {
		t.Fatalf("unwrap failed")
	}
	if err.Error() == "" || err.Reason != "ticket_expired" {
		t.Fatalf("unexpected error fields: %+v", err)
	}
}

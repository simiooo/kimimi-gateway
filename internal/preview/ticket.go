package preview

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// DefaultTicketTTL is the default ticket lifetime (PLAN §7.6: 5 min).
	DefaultTicketTTL = 5 * time.Minute

	ticketVersion   = 1
	ticketScopeRead = "preview_read"
	secretKeySize   = 32
	secretFileName  = "preview_ticket_secret"
	nonceSize       = 8
)

// Ticket sentinel errors. Callers distinguish ErrTicketExpired (client should
// re-sign manifest and retry once) from ErrTicketInvalid.
var (
	ErrTicketExpired = errors.New("preview: ticket expired")
	ErrTicketInvalid = errors.New("preview: ticket invalid")
)

// TicketError wraps a ticket sentinel with a client-facing reason.
type TicketError struct {
	Kind   error
	Reason string
}

func (e *TicketError) Error() string { return e.Kind.Error() }
func (e *TicketError) Unwrap() error { return e.Kind }

// TicketClaims is the signed ticket payload. The JSON field names are part of
// the stable compact wire format.
type TicketClaims struct {
	Version     int    `json:"v"`
	RealPath    string `json:"rp"`
	Size        int64  `json:"sz"`
	MtimeMs     int64  `json:"mt"`
	Scope       string `json:"sc"`
	UserID      string `json:"u"`
	ExpiresAtMs int64  `json:"exp"`
	Nonce       string `json:"nb"`
}

// TicketSigner issues and verifies stateless HMAC-SHA256 preview tickets.
type TicketSigner struct {
	key []byte
	ttl time.Duration
}

// NewTicketSigner creates a signer with the default 5 minute TTL.
func NewTicketSigner(key []byte) *TicketSigner {
	return NewTicketSignerWithTTL(key, DefaultTicketTTL)
}

// NewTicketSignerWithTTL creates a signer with a custom TTL (<=0 falls back to
// DefaultTicketTTL).
func NewTicketSignerWithTTL(key []byte, ttl time.Duration) *TicketSigner {
	k := append([]byte(nil), key...)
	if ttl <= 0 {
		ttl = DefaultTicketTTL
	}
	return &TicketSigner{key: k, ttl: ttl}
}

// TTL returns the configured ticket lifetime.
func (s *TicketSigner) TTL() time.Duration {
	if s == nil || s.ttl <= 0 {
		return DefaultTicketTTL
	}
	return s.ttl
}

func (s *TicketSigner) signPayload(payloadB64 string) ([]byte, error) {
	if s == nil || len(s.key) == 0 {
		return nil, errors.New("preview: ticket signer key is empty")
	}
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte(payloadB64))
	return mac.Sum(nil), nil
}

// Issue signs a ticket bound to a resolved realpath, file size/mtime, user and
// read scope. The ticket is valid while now < ExpiresAtMs.
func (s *TicketSigner) Issue(realPath string, size, mtimeMs int64, userID string, now time.Time) (string, TicketClaims, error) {
	if s == nil || len(s.key) == 0 {
		return "", TicketClaims{}, errors.New("preview: ticket signer key is empty")
	}
	if strings.TrimSpace(realPath) == "" || userID == "" {
		return "", TicketClaims{}, errors.New("preview: ticket requires realpath and user")
	}
	nonce := make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return "", TicketClaims{}, fmt.Errorf("preview: generate ticket nonce: %w", err)
	}
	claims := TicketClaims{
		Version:     ticketVersion,
		RealPath:    realPath,
		Size:        size,
		MtimeMs:     mtimeMs,
		Scope:       ticketScopeRead,
		UserID:      userID,
		ExpiresAtMs: now.Add(s.TTL()).UnixMilli(),
		Nonce:       base64.RawURLEncoding.EncodeToString(nonce),
	}
	token, err := s.signClaims(claims)
	if err != nil {
		return "", TicketClaims{}, err
	}
	return token, claims, nil
}

func (s *TicketSigner) signClaims(claims TicketClaims) (string, error) {
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("preview: marshal ticket claims: %w", err)
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(payload)
	sig, err := s.signPayload(payloadB64)
	if err != nil {
		return "", err
	}
	return payloadB64 + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// Verify validates the token signature, version, scope and expiry.
func (s *TicketSigner) Verify(ticket string, now time.Time) (*TicketClaims, *TicketError) {
	invalid := &TicketError{Kind: ErrTicketInvalid, Reason: "ticket_invalid"}
	if s == nil || len(s.key) == 0 || ticket == "" {
		return nil, invalid
	}
	payloadB64, sigB64, found := strings.Cut(ticket, ".")
	if !found || payloadB64 == "" || sigB64 == "" || strings.Contains(sigB64, ".") {
		return nil, invalid
	}
	payload, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		return nil, invalid
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return nil, invalid
	}
	wantSig, err := s.signPayload(payloadB64)
	if err != nil {
		return nil, invalid
	}
	if !hmac.Equal(gotSig, wantSig) {
		return nil, invalid
	}
	var claims TicketClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil, invalid
	}
	if claims.Version != ticketVersion || claims.Scope != ticketScopeRead || claims.RealPath == "" || claims.UserID == "" {
		return nil, invalid
	}
	if claims.ExpiresAtMs <= now.UnixMilli() {
		return nil, &TicketError{Kind: ErrTicketExpired, Reason: "ticket_expired"}
	}
	return &claims, nil
}

// LoadOrCreateSecretKey loads the persistent 32-byte preview ticket secret
// from <dataDir>/preview_ticket_secret (mode 0600), generating it on first
// use. Existing keys are reused so tickets survive restarts.
func LoadOrCreateSecretKey(dataDir string) ([]byte, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("preview: data dir is required")
	}
	path := filepath.Join(dataDir, secretFileName)
	if key, err := readSecretKey(path); err == nil {
		return key, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("preview: create data dir: %w", err)
	}
	key := make([]byte, secretKeySize)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("preview: generate ticket secret: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return readSecretKey(path)
		}
		return nil, fmt.Errorf("preview: create ticket secret: %w", err)
	}
	if _, werr := f.Write(key); werr != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, fmt.Errorf("preview: write ticket secret: %w", werr)
	}
	if cerr := f.Close(); cerr != nil {
		_ = os.Remove(path)
		return nil, fmt.Errorf("preview: close ticket secret: %w", cerr)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return nil, fmt.Errorf("preview: chmod ticket secret: %w", err)
	}
	return key, nil
}

func readSecretKey(path string) ([]byte, error) {
	key, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(key) != secretKeySize {
		return nil, fmt.Errorf("preview: ticket secret %s has invalid length %d", secretFileName, len(key))
	}
	return key, nil
}

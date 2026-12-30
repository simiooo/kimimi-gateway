package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/url"
	"strings"
	"unicode"
)

const (
	// BootstrapLinkScheme is the bootstrap deep-link prefix used by the
	// terminal QR code and the App.
	BootstrapLinkScheme = "kimiapp://bootstrap"
	// bootstrapCodeLen is the number of random alphabet characters in a
	// bootstrap code (without the formatting hyphen).
	bootstrapCodeLen = 8
	// bootstrapAlphabet has 32 unambiguous uppercase characters (no 0/O/1/I),
	// giving 5 bits per character and 40 bits total entropy.
	bootstrapAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
)

// GenerateBootstrapCode returns a fresh short bootstrap code in XXXX-XXXX
// format (40 bits of entropy from crypto/rand).
func GenerateBootstrapCode() (string, error) {
	buf := make([]byte, bootstrapCodeLen)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("auth: generate bootstrap code: %w", err)
	}
	var b strings.Builder
	b.Grow(bootstrapCodeLen + 1)
	for i, v := range buf {
		if i == bootstrapCodeLen/2 {
			b.WriteByte('-')
		}
		b.WriteByte(bootstrapAlphabet[int(v)&31])
	}
	return b.String(), nil
}

// NormalizeBootstrapToken canonicalizes a bootstrap code for forgiving input:
// uppercase, with hyphens and whitespace removed. Legacy 64-char tokens keep
// their character set (only case-folded) and still match via the exact path.
func NormalizeBootstrapToken(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r == '-' || unicode.IsSpace(r) {
			continue
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}

// bootstrapTokenMatches compares the stored bootstrap token with user input in
// constant time. It accepts an exact match of the stored value (legacy tokens)
// as well as a normalized match (case-insensitive, hyphens/whitespace ignored).
func bootstrapTokenMatches(stored, provided string) bool {
	stored = strings.TrimSpace(stored)
	provided = strings.TrimSpace(provided)
	if stored == "" || provided == "" {
		return false
	}
	exactA := sha256.Sum256([]byte(stored))
	exactB := sha256.Sum256([]byte(provided))
	exact := subtle.ConstantTimeCompare(exactA[:], exactB[:])

	normA := sha256.Sum256([]byte(NormalizeBootstrapToken(stored)))
	normB := sha256.Sum256([]byte(NormalizeBootstrapToken(provided)))
	normalized := subtle.ConstantTimeCompare(normA[:], normB[:])
	return exact|normalized == 1
}

// BuildBootstrapURL builds the bootstrap deep link used by the startup QR code:
// kimiapp://bootstrap?url=<encoded baseURL>&token=<encoded code>.
func BuildBootstrapURL(baseURL, bootstrapToken string) string {
	baseURL = strings.TrimSpace(baseURL)
	bootstrapToken = strings.TrimSpace(bootstrapToken)
	var b strings.Builder
	b.WriteString(BootstrapLinkScheme)
	sep := byte('?')
	if baseURL != "" {
		b.WriteByte(sep)
		b.WriteString("url=")
		b.WriteString(url.QueryEscape(baseURL))
		sep = '&'
	}
	if bootstrapToken != "" {
		b.WriteByte(sep)
		b.WriteString("token=")
		b.WriteString(url.QueryEscape(bootstrapToken))
	}
	return b.String()
}

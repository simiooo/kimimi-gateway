package auth

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/crypto/argon2"
)

// Params configures Argon2id hashing.
type Params struct {
	Time    uint32 // iterations
	Memory  uint32 // KiB
	Threads uint8  // parallelism
	SaltLen uint32
	KeyLen  uint32
}

// DefaultParams are the production Argon2id parameters: 32 MiB, 2 iterations,
// 4 threads (~100ms on a modern desktop CPU, below the 150ms budget).
var DefaultParams = Params{Time: 2, Memory: 32 * 1024, Threads: 4, SaltLen: 16, KeyLen: 32}

// TestParams are low-cost parameters for unit tests only. Never use in
// production.
var TestParams = Params{Time: 1, Memory: 8 * 1024, Threads: 1, SaltLen: 16, KeyLen: 32}

const (
	minSaltLen       = 16
	minHashLen       = 16
	maxHashLen       = 1024
	maxArgonMemoryKi = 4 * 1024 * 1024 // 4 GiB sanity cap on decoded params
	maxArgonTime     = 64
	maxArgonThreads  = 64
)

func (p Params) withDefaults() Params {
	if p.Time == 0 {
		p.Time = DefaultParams.Time
	}
	if p.Memory == 0 {
		p.Memory = DefaultParams.Memory
	}
	if p.Threads == 0 {
		p.Threads = DefaultParams.Threads
	}
	if p.SaltLen == 0 {
		p.SaltLen = DefaultParams.SaltLen
	}
	if p.KeyLen == 0 {
		p.KeyLen = DefaultParams.KeyLen
	}
	return p
}

// HashPassword derives an Argon2id hash encoded as a self-contained PHC-style
// string: $argon2id$v=19$m=<KiB>,t=<iters>,p=<threads>$<b64salt>$<b64hash>.
func HashPassword(password string, params Params) (string, error) {
	p := params.withDefaults()
	if p.SaltLen < minSaltLen {
		return "", fmt.Errorf("auth: argon2 salt length too small")
	}
	if p.KeyLen < minHashLen || p.KeyLen > maxHashLen {
		return "", fmt.Errorf("auth: argon2 key length out of range")
	}
	if p.Time > maxArgonTime || p.Threads > maxArgonThreads || p.Memory > maxArgonMemoryKi {
		return "", fmt.Errorf("auth: argon2 params out of range")
	}
	salt := make([]byte, p.SaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("auth: generate salt: %w", err)
	}
	key := argon2.IDKey([]byte(password), salt, p.Time, p.Memory, p.Threads, p.KeyLen)
	enc := base64.RawStdEncoding
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version, p.Memory, p.Time, p.Threads, enc.EncodeToString(salt), enc.EncodeToString(key)), nil
}

// encodedHash is a parsed PHC Argon2id hash.
type encodedHash struct {
	params Params
	salt   []byte
	hash   []byte
}

// parsePasswordHash parses and validates a PHC-formatted Argon2id hash.
func parsePasswordHash(encoded string) (*encodedHash, error) {
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[0] != "" {
		return nil, fmt.Errorf("auth: malformed password hash")
	}
	if parts[1] != "argon2id" {
		return nil, fmt.Errorf("auth: unsupported password hash algorithm")
	}
	version, err := strconv.Atoi(strings.TrimPrefix(parts[2], "v="))
	if err != nil || !strings.HasPrefix(parts[2], "v=") || version != argon2.Version {
		return nil, fmt.Errorf("auth: unsupported argon2 version")
	}
	var memory, iterations uint32
	var threads uint8
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &memory, &iterations, &threads); err != nil {
		return nil, fmt.Errorf("auth: malformed argon2 params")
	}
	if memory == 0 || memory > maxArgonMemoryKi || iterations == 0 || iterations > maxArgonTime || threads == 0 || threads > maxArgonThreads {
		return nil, fmt.Errorf("auth: argon2 params out of range")
	}
	enc := base64.RawStdEncoding
	salt, err := enc.DecodeString(strings.TrimRight(parts[4], "="))
	if err != nil {
		return nil, fmt.Errorf("auth: malformed salt encoding")
	}
	if len(salt) < minSaltLen {
		return nil, fmt.Errorf("auth: salt too short")
	}
	hash, err := enc.DecodeString(strings.TrimRight(parts[5], "="))
	if err != nil {
		return nil, fmt.Errorf("auth: malformed hash encoding")
	}
	if len(hash) < minHashLen || len(hash) > maxHashLen {
		return nil, fmt.Errorf("auth: hash length out of range")
	}
	return &encodedHash{
		params: Params{Time: iterations, Memory: memory, Threads: threads, SaltLen: uint32(len(salt)), KeyLen: uint32(len(hash))},
		salt:   salt,
		hash:   hash,
	}, nil
}

// VerifyPassword checks password against a PHC-encoded Argon2id hash using a
// constant-time comparison. A malformed hash returns an error (and ok=false).
func VerifyPassword(password, encoded string) (bool, error) {
	parsed, err := parsePasswordHash(encoded)
	if err != nil {
		return false, err
	}
	key := argon2.IDKey([]byte(password), parsed.salt, parsed.params.Time, parsed.params.Memory, parsed.params.Threads, parsed.params.KeyLen)
	return subtle.ConstantTimeCompare(key, parsed.hash) == 1, nil
}

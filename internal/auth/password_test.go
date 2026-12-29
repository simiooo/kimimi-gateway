package auth

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHashPasswordAndVerify(t *testing.T) {
	hash, err := HashPassword("correct horse battery staple", TestParams)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(hash, "$argon2id$v=19$m=8192,t=1,p=1$"))
	require.Equal(t, 6, len(strings.Split(hash, "$")))

	ok, err := VerifyPassword("correct horse battery staple", hash)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = VerifyPassword("wrong password", hash)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestHashPasswordDifferentSalts(t *testing.T) {
	h1, err := HashPassword("same-password-123", TestParams)
	require.NoError(t, err)
	h2, err := HashPassword("same-password-123", TestParams)
	require.NoError(t, err)
	require.NotEqual(t, h1, h2)
	// Both must verify against the same plaintext.
	for _, h := range []string{h1, h2} {
		ok, err := VerifyPassword("same-password-123", h)
		require.NoError(t, err)
		require.True(t, ok)
	}
}

func TestHashPasswordDefaultParamsVerify(t *testing.T) {
	hash, err := HashPassword("production-password", DefaultParams)
	require.NoError(t, err)
	require.Contains(t, hash, "m=32768,t=2,p=4")
	ok, err := VerifyPassword("production-password", hash)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestHashPasswordRejectsBadParams(t *testing.T) {
	_, err := HashPassword("pw", Params{Time: 1, Memory: 1024, Threads: 1, SaltLen: 8, KeyLen: 32})
	require.Error(t, err)
	_, err = HashPassword("pw", Params{Time: 1, Memory: 1024, Threads: 1, SaltLen: 16, KeyLen: 8})
	require.Error(t, err)
	_, err = HashPassword("pw", Params{Time: maxArgonTime + 1, Memory: 1024, Threads: 1, SaltLen: 16, KeyLen: 32})
	require.Error(t, err)
}

func TestVerifyPasswordMalformedEncoded(t *testing.T) {
	good, err := HashPassword("secret-password", TestParams)
	require.NoError(t, err)
	parts := strings.Split(good, "$")

	cases := map[string]string{
		"empty":         "",
		"plaintext":     "not-a-hash",
		"too-few-parts": "$argon2id$v=19$m=8192,t=1,p=1$abc",
		"wrong-alg":     strings.Replace(good, "argon2id", "argon2i", 1),
		"wrong-version": strings.Replace(good, "v=19", "v=18", 1),
		"short-salt":    "$argon2id$v=19$m=8192,t=1,p=1$" + parts[4][:4] + "$" + parts[5],
		"bad-salt-b64":  "$argon2id$v=19$m=8192,t=1,p=1$!!!notbase64!!!$" + parts[5],
		"bad-hash-b64":  "$argon2id$v=19$m=8192,t=1,p=1$" + parts[4] + "$!!!notbase64!!!",
		"short-hash":    "$argon2id$v=19$m=8192,t=1,p=1$" + parts[4] + "$AAAAAAAA",
		"zero-memory":   "$argon2id$v=19$m=0,t=1,p=1$" + parts[4] + "$" + parts[5],
		"huge-memory":   "$argon2id$v=19$m=999999999,t=1,p=1$" + parts[4] + "$" + parts[5],
		"bad-params":    "$argon2id$v=19$bogus$" + parts[4] + "$" + parts[5],
	}
	for name, encoded := range cases {
		t.Run(name, func(t *testing.T) {
			ok, err := VerifyPassword("secret-password", encoded)
			require.Error(t, err)
			require.False(t, ok)
		})
	}
}

func BenchmarkHashPasswordDefault(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_, err := HashPassword("benchmark-password", DefaultParams)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHashPasswordDefaultDuration(b *testing.B) {
	start := time.Now()
	for i := 0; i < 5; i++ {
		if _, err := HashPassword("benchmark-password", DefaultParams); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(time.Since(start).Milliseconds())/5, "ms/op")
}

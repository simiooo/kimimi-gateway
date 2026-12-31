package selfupdate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

type fakeGitHub struct {
	releases []Release
	files    map[string][]byte
}

func (f *fakeGitHub) ListReleases(ctx context.Context) ([]Release, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return f.releases, nil
}

func (f *fakeGitHub) DownloadToFile(ctx context.Context, url, destPath string, maxBytes int64) (string, error) {
	b, ok := f.files[url]
	if !ok {
		return "", errors.New("not found")
	}
	if int64(len(b)) > maxBytes {
		return "", errors.New("too large")
	}
	h := sha256Hex(b)
	if err := writeAtomic(destPath, b, 0o600); err != nil {
		return "", err
	}
	return h, nil
}

func TestControllerCheckPicksLatestPrerelease(t *testing.T) {
	gh := &fakeGitHub{releases: []Release{
		{TagName: "v0.2.0-alpha.13", Prerelease: true, HTMLURL: "https://example/13", Assets: []ReleaseAsset{
			{Name: archiveAssetName("0.2.0-alpha.13", "linux", "amd64")},
		}},
		{TagName: "v0.2.0-alpha.99", Draft: true, Prerelease: true},
		{TagName: "v0.2.0-alpha.9", Prerelease: true},
	}}
	c := NewController(t.TempDir(), "0.2.0-alpha.12", gh)
	c.goos, c.goarch = "linux", "amd64"
	res, err := c.Check(context.Background())
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if res.LatestVersion != "0.2.0-alpha.13" || !res.UpdateAvailable || !res.PlatformSupported || res.CurrentVersion != "0.2.0-alpha.12" {
		t.Fatalf("unexpected check result: %+v", res)
	}

	c.goos = "darwin"
	res2, err := c.Check(context.Background())
	if err != nil {
		t.Fatalf("Check darwin: %v", err)
	}
	if res2.PlatformSupported {
		t.Fatalf("expected platform unsupported for darwin asset missing")
	}
}

func TestControllerApplyGuards(t *testing.T) {
	dir := t.TempDir()
	c := NewController(dir, "0.2.0-alpha.12", &fakeGitHub{})
	c.supervisedFn = func() bool { return false }

	if _, err := c.Apply("latest"); err == nil {
		t.Fatal("expected SUPERVISOR_REQUIRED error")
	} else {
		var se *Error
		if !errors.As(err, &se) || se.Code != 40930 || se.HTTPStatus != 409 {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if _, err := c.Apply("../evil"); err == nil {
		t.Fatal("expected validation error for traversal version")
	} else {
		var se *Error
		if !errors.As(err, &se) || se.HTTPStatus != 400 {
			t.Fatalf("unexpected error for invalid version: %v", err)
		}
	}

	c.supervisedFn = func() bool { return true }
	st, err := c.Apply("v0.2.0-alpha.13")
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if st.State != StateQueued || st.ToVersion != "0.2.0-alpha.13" {
		t.Fatalf("unexpected queued status: %+v", st)
	}
	if _, err := c.Apply("0.2.0-alpha.14"); err == nil {
		t.Fatal("expected conflict while queued")
	} else {
		var se *Error
		if !errors.As(err, &se) || se.HTTPStatus != 409 || se.Code != 40901 {
			t.Fatalf("unexpected conflict error: %v", err)
		}
	}
}

func TestAdminHandlerPermissionsAndEnvelope(t *testing.T) {
	c := NewController(t.TempDir(), "0.2.0-alpha.12", &fakeGitHub{releases: []Release{
		{TagName: "v0.2.0-alpha.12", Assets: []ReleaseAsset{{Name: archiveAssetName("0.2.0-alpha.12", "linux", "amd64")}}},
	}})
	c.goos, c.goarch = "linux", "amd64"

	var role tenancy.SystemRole
	authed := true
	h := NewAdminHandler(c, func(r *http.Request) (tenancy.Principal, bool) {
		if !authed {
			return tenancy.Principal{}, false
		}
		return tenancy.Principal{UserID: "u1", SystemRole: role}, true
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/update", nil)
	rec := httptest.NewRecorder()
	authed = false
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Fatalf("unauth status = %d", rec.Code)
	}

	authed = true
	role = tenancy.SystemRoleMember
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 403 {
		t.Fatalf("non-admin status = %d", rec.Code)
	}

	role = tenancy.SystemRoleAdmin
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("admin status = %d body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || env["code"].(float64) != 0 {
		t.Fatalf("bad envelope: %v %s", err, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/admin/update", bytes.NewBufferString(`{"version":"0.2.0-alpha.13"}`)))
	if rec.Code != 409 {
		t.Fatalf("unsupervised apply status = %d body=%s", rec.Code, rec.Body.String())
	}
}

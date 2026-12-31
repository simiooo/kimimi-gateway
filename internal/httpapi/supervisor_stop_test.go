package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHandleSupervisorStopAuth(t *testing.T) {
	a := &App{}
	req := httptest.NewRequest(http.MethodPost, "/internal/supervisor/stop", nil)
	req.RemoteAddr = "127.0.0.1:12345"

	rec := httptest.NewRecorder()
	t.Setenv("KIMIMI_SUPERVISOR_TOKEN", "")
	a.handleSupervisorStop(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled stop status = %d", rec.Code)
	}

	t.Setenv("KIMIMI_SUPERVISOR_TOKEN", "secret-token")
	rec = httptest.NewRecorder()
	req.Header.Set("X-Supervisor-Token", "wrong")
	a.handleSupervisorStop(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("wrong token status = %d", rec.Code)
	}

	req.Header.Set("X-Supervisor-Token", "secret-token")
	req.RemoteAddr = "203.0.113.10:12345"
	rec = httptest.NewRecorder()
	a.handleSupervisorStop(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-loopback status = %d", rec.Code)
	}
}

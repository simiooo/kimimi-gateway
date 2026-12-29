package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

func TestMergeHandlerPreservesRoutesMiddlewareAndParams(t *testing.T) {
	subA := chi.NewRouter()
	subA.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Add("X-MW", "a-root")
			next.ServeHTTP(w, r)
		})
	})
	subA.Route("/api/v1", func(r chi.Router) {
		r.Get("/alpha/{alpha_id}", func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("alpha:" + chi.URLParam(r, "alpha_id")))
		})
		r.Group(func(r chi.Router) {
			r.Use(func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Add("X-MW", "a-group")
					next.ServeHTTP(w, r)
				})
			})
			r.Post("/alpha/{alpha_id}:act", func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte("act:" + chi.URLParam(r, "alpha_id")))
			})
		})
	})

	subB := chi.NewRouter()
	subB.Route("/api/v1", func(r chi.Router) {
		r.Get("/beta/{beta_id}", func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("beta:" + chi.URLParam(r, "beta_id")))
		})
	})

	root := chi.NewRouter()
	if err := MergeHandler(root, subA); err != nil {
		t.Fatalf("merge A: %v", err)
	}
	if err := mergeHandler(root, subB); err != nil {
		t.Fatalf("merge B: %v", err)
	}

	rec := httptest.NewRecorder()
	root.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/alpha/xyz", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "alpha:xyz" {
		t.Fatalf("alpha route: code=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Values("X-MW"); len(got) != 1 || got[0] != "a-root" {
		t.Fatalf("alpha middleware chain = %v", got)
	}

	rec = httptest.NewRecorder()
	root.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/alpha/abc:act", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "act:abc" {
		t.Fatalf("action route: code=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := strings.Join(rec.Header().Values("X-MW"), ","); got != "a-root,a-group" {
		t.Fatalf("action middleware chain = %q", got)
	}

	rec = httptest.NewRecorder()
	root.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/beta/42", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "beta:42" {
		t.Fatalf("beta route: code=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestMergeHandlerRejectsNonChiHandler(t *testing.T) {
	root := chi.NewRouter()
	if err := MergeHandler(root, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})); err == nil {
		t.Fatal("expected error for non-chi handler")
	}
}

package httpapi

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/go-chi/chi/v5"
)

// MergeHandler copies every route registered in sub (which must be a chi
// router implementing chi.Routes) onto target, preserving route-level
// middleware chains and named URL parameters. Sub-routers created by the
// business packages each own an independent chi router with their own
// /api/v1 route tree, so count "mounting" them onto a parent with Mount("/")
// would panic in chi v5; walking and re-registering routes is the supported
// composition path.
func MergeHandler(target chi.Router, sub http.Handler) error {
	return mergeHandler(target, sub)
}

func mergeHandler(target chi.Router, sub http.Handler) error {
	if target == nil {
		return errors.New("httpapi: merge target router is nil")
	}
	routes, ok := sub.(chi.Routes)
	if !ok {
		return fmt.Errorf("httpapi: handler %T does not implement chi.Routes", sub)
	}
	return chi.Walk(routes, func(method, route string, handler http.Handler, middlewares ...func(http.Handler) http.Handler) error {
		if handler == nil {
			return nil
		}
		for i := len(middlewares) - 1; i >= 0; i-- {
			if middlewares[i] != nil {
				handler = middlewares[i](handler)
			}
		}
		target.Method(method, route, handler)
		return nil
	})
}

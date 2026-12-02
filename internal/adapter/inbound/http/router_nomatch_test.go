package http

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
)

func TestNewRouter_AnUnknownPath_IsTheLibrarysRouteNotFoundProblem(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := NewRouter(testRouterConfig())

	cases := []struct {
		name   string
		method string
		path   string
	}{
		{"a path next to the ticket mint path", http.MethodPost, "/api/v1/stream/ticket"},
		{"a path under no route group", http.MethodGet, "/v2/stream"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))

			p := gwBAssertProblem(t, w, http.StatusNotFound, "ROUTE_NOT_FOUND", "No route matches the request path.")
			assert.Equal(t, tc.path, p.Instance)
		})
	}
}

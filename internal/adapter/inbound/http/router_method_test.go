package http

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/domain"
)

func TestRouter_AnUndeclaredMethodOnAKnownPathIsMethodNotAllowed(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct{ method, path, allow string }{
		{http.MethodTrace, "/healthz", "GET"},
		{http.MethodPost, "/readyz", "GET"},
		{http.MethodDelete, "/api/v1/stream", "GET"},
		{http.MethodGet, "/api/v1/stream/tickets", "POST"},
		{http.MethodPut, "/api/v1/internal/events", "POST"},
	}
	for _, tc := range cases {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			r := NewRouter(routerConfigWithFakes(&fakeEventStore{}, &fakeTicketStore{tickets: map[string]domain.Ticket{}}))
			w := httptest.NewRecorder()

			r.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))

			require.Equal(t, http.StatusMethodNotAllowed, w.Code, w.Body.String())
			assert.Equal(t, tc.allow, w.Header().Get("Allow"))
			p := gwBAssertProblem(t, w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "The route does not support the request method.")
			assert.Equal(t, tc.path, p.Instance)
		})
	}
}

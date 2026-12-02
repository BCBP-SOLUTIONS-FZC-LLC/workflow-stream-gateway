package http

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/domain"
)

func TestRouter_AnEncodedSlashToAnExistingRouteIsRouteNotFoundAndNothingIsIngested(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := &fakeEventStore{}
	r := NewRouter(routerConfigWithFakes(store, &fakeTicketStore{tickets: map[string]domain.Ticket{}}))
	w := httptest.NewRecorder()

	r.ServeHTTP(w, systemCallerPost("/api/v1/internal%2Fevents", validTaskCreatedEnvelope))

	gwBAssertProblem(t, w, http.StatusNotFound, "ROUTE_NOT_FOUND", "No route matches the request path.")
	assert.Zero(t, store.appendCalls+store.broadcastCalls+store.departmentCalls)
}

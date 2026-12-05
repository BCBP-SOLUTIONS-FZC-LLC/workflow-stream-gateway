package middleware

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func gwCEngine() *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequireSystemCaller(testCallerRoles))
	r.POST("/api/v1/internal/events", func(c *gin.Context) { c.Status(http.StatusOK) })
	return r
}

func TestGwCRequireSystemCaller_ARefusalIsTheSharedProblemWithTheCallersTraceID(t *testing.T) {
	cases := []struct {
		name    string
		headers map[string]string
	}{
		{"no caller identity at all", nil},
		{"a user without the system role", map[string]string{"x-user-id": "00000000-0000-4000-8000-0000000000d1", "x-tenant-roles": "tenant_admin"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/internal/events", nil)
			req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()

			gwCEngine().ServeHTTP(rec, req)

			require.Equal(t, http.StatusUnauthorized, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			var body map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
			assert.NotEmpty(t, body["timestamp"])
			delete(body, "timestamp")
			assert.Equal(t, map[string]any{
				"type":      "https://errors.company.com/platform/unauthorized",
				"title":     "Unauthorized",
				"status":    float64(http.StatusUnauthorized),
				"detail":    "missing or invalid internal caller identity",
				"instance":  "/api/v1/internal/events",
				"errorCode": "UNAUTHORIZED",
				"traceId":   "4bf92f3577b34da6a3ce929d0e0e4736",
			}, body)
		})
	}
}

func TestGwCRequireSystemCaller_ARefusalWithoutATraceparentStillCarriesATraceID(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/internal/events", nil)
	rec := httptest.NewRecorder()

	gwCEngine().ServeHTTP(rec, req)

	require.Equal(t, http.StatusUnauthorized, rec.Code)
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
	assert.NotEmpty(t, body["traceId"])
	assert.NotContains(t, body, "trace_id")
	assert.NotContains(t, body, "request_id")
	assert.Equal(t, "UNAUTHORIZED", body["errorCode"])
}

package middleware

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/observability/obstest"
)

var testCallerRoles = []string{"iam-system", "llm-system"}

func newTestEngine() *gin.Engine {
	return newTestEngineWithRoles(testCallerRoles)
}

func newTestEngineWithRoles(roles []string) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequireSystemCaller(roles))
	r.POST("/internal/events", func(c *gin.Context) { c.Status(http.StatusOK) })
	return r
}

func TestRequireSystemCaller_AdmitsExactlyTheConfiguredRoles(t *testing.T) {
	tests := map[string]struct {
		roles      []string
		header     string
		wantStatus int
	}{
		"first configured role passes":         {testCallerRoles, "iam-system", http.StatusOK},
		"second configured role passes":        {testCallerRoles, "llm-system", http.StatusOK},
		"second role among others passes":      {testCallerRoles, "tenant_admin, llm-system ,x", http.StatusOK},
		"a role outside the list is refused":   {testCallerRoles, "billing-system", http.StatusUnauthorized},
		"a role removed from the list is gone": {[]string{"iam-system"}, "llm-system", http.StatusUnauthorized},
		"a single custom role passes":          {[]string{"billing-system"}, "billing-system", http.StatusOK},
		"the former role is not built in":      {[]string{"billing-system"}, "iam-system", http.StatusUnauthorized},
		"an empty list admits nobody":          {nil, "iam-system", http.StatusUnauthorized},
		"role match stays exact across a list": {testCallerRoles, "llm-system-x,not-llm-system", http.StatusUnauthorized},
		"role match stays case sensitive":      {testCallerRoles, "LLM-System", http.StatusUnauthorized},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/internal/events", nil)
			req.Header.Set("x-user-id", "u")
			req.Header.Set("x-tenant-roles", tt.header)
			rec := httptest.NewRecorder()
			newTestEngineWithRoles(tt.roles).ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
		})
	}
}

func TestRequireSystemCaller(t *testing.T) {
	tests := map[string]struct {
		headers    map[string]string
		wantStatus int
	}{
		"system caller passes":                     {map[string]string{"x-user-id": "iam-system", "x-tenant-roles": "iam-system"}, http.StatusOK},
		"role among several passes":                {map[string]string{"x-user-id": "u", "x-tenant-roles": "tenant_admin, iam-system"}, http.StatusOK},
		"entries are trimmed":                      {map[string]string{"x-user-id": "u", "x-tenant-roles": "  iam-system  ,x"}, http.StatusOK},
		"no headers rejected":                      {nil, http.StatusUnauthorized},
		"missing user id rejected":                 {map[string]string{"x-tenant-roles": "iam-system"}, http.StatusUnauthorized},
		"blank user id rejected":                   {map[string]string{"x-user-id": "   ", "x-tenant-roles": "iam-system"}, http.StatusUnauthorized},
		"missing roles rejected":                   {map[string]string{"x-user-id": "iam-system"}, http.StatusUnauthorized},
		"other role rejected":                      {map[string]string{"x-user-id": "u", "x-tenant-roles": "tenant_admin"}, http.StatusUnauthorized},
		"role match is case sensitive":             {map[string]string{"x-user-id": "u", "x-tenant-roles": "IAM-System"}, http.StatusUnauthorized},
		"role match is exact":                      {map[string]string{"x-user-id": "u", "x-tenant-roles": "iam-system-x,not-iam-system"}, http.StatusUnauthorized},
		"the old token header alone is rejected":   {map[string]string{"x-internal-token": "secret"}, http.StatusUnauthorized},
		"the old token header does not add a role": {map[string]string{"x-user-id": "u", "x-internal-token": "secret"}, http.StatusUnauthorized},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/internal/events", nil)
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			newTestEngine().ServeHTTP(rec, req)

			require.Equal(t, tt.wantStatus, rec.Code)
			if tt.wantStatus != http.StatusUnauthorized {
				return
			}
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			p, err := problem.Decode(bytes.NewReader(rec.Body.Bytes()))
			require.NoError(t, err)
			assert.Equal(t, problem.TypeUnauthorized.URI(""), p.Type)
			assert.Equal(t, "UNAUTHORIZED", p.ErrorCode)
			assert.NotEmpty(t, p.TraceID)
			assert.Equal(t, "missing or invalid internal caller identity", p.Detail)
			assert.Equal(t, "/internal/events", p.Instance)
		})
	}
}

func TestRequireSystemCaller_CountsRejectionsByReason(t *testing.T) {
	obstest.Init(t)
	const metric = "workflow_stream_gateway_internal_auth_rejected_total"
	count := func(reason string) float64 { return obstest.Sum(t, metric, map[string]string{"reason": reason}) }
	both := func() float64 { return count("missing_user") + count("missing_role") }

	cases := []struct {
		name    string
		headers map[string]string
		reason  string
	}{
		{"no user id", map[string]string{"x-tenant-roles": "iam-system"}, "missing_user"},
		{"blank user id", map[string]string{"x-user-id": "  ", "x-tenant-roles": "iam-system"}, "missing_user"},
		{"nothing at all names the user first", nil, "missing_user"},
		{"no role", map[string]string{"x-user-id": "u"}, "missing_role"},
		{"another role", map[string]string{"x-user-id": "u", "x-tenant-roles": "tenant_admin"}, "missing_role"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before, otherBefore := count(tc.reason), both()-count(tc.reason)

			req := httptest.NewRequest(http.MethodPost, "/internal/events", nil)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			newTestEngine().ServeHTTP(rec, req)

			require.Equal(t, http.StatusUnauthorized, rec.Code)
			assert.Equal(t, before+1, count(tc.reason))
			assert.Equal(t, otherBefore, both()-count(tc.reason), "only the matching reason moves")
		})
	}

	t.Run("an admitted caller is not counted", func(t *testing.T) {
		before := both()

		req := httptest.NewRequest(http.MethodPost, "/internal/events", nil)
		req.Header.Set("x-user-id", "iam-system")
		req.Header.Set("x-tenant-roles", "iam-system")
		rec := httptest.NewRecorder()
		newTestEngine().ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, before, both())
	})
}

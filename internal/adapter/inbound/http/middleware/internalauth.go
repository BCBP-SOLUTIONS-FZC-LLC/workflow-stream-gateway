package middleware

import (
	"net/http"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/observability"
)

func RequireSystemCaller(allowedRoles []string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if reason := rejectionReason(c, allowedRoles); reason != "" {
			recordRejection(reason)
			gincommon.AbortWithProblem(c, problem.NewUnauthorizedError("missing or invalid internal caller identity"))
			return
		}
		c.Next()
	}
}

func recordRejection(reason string) {
	if observability.InternalAuthRejectedTotal != nil {
		observability.InternalAuthRejectedTotal.WithLabelValues(reason).Inc()
	}
}

func rejectionReason(c *gin.Context, allowedRoles []string) string {
	switch {
	case strings.TrimSpace(c.GetHeader("x-user-id")) == "":
		return "missing_user"
	case !hasAllowedRole(c.GetHeader("x-tenant-roles"), allowedRoles):
		return "missing_role"
	}
	return ""
}

func hasAllowedRole(roles string, allowedRoles []string) bool {
	for _, r := range strings.Split(roles, ",") {
		if slices.Contains(allowedRoles, strings.TrimSpace(r)) {
			return true
		}
	}
	return false
}

const maxBodyBytes = 10 << 20

func LimitRequestBody() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBodyBytes)
		c.Next()
	}
}

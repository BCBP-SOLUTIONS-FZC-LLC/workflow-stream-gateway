package http

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/observability"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/usecase"
)

const (
	headerDepartments  = "x-departments"
	headerPlan         = "x-plan"
	headerFeatureFlags = "x-feature-flags"
)

type TicketHandler struct {
	tickets *usecase.TicketService
}

func NewTicketHandler(tickets *usecase.TicketService) *TicketHandler {
	return &TicketHandler{tickets: tickets}
}

func (h *TicketHandler) Mint(c *gin.Context) {
	rc, ok := gincommon.RequestContext(c)
	if !ok || rc.TenantID == "" || rc.UserID == "" {
		abortWithProblem(c, problem.NewUnauthorizedError("missing gateway identity headers"))
		return
	}

	departments := splitDepartments(c.GetHeader(headerDepartments))
	if !canonicalIdentity(rc.TenantID, rc.UserID, departments) {
		abortWithProblem(c, problem.NewUnauthorizedError("invalid gateway identity headers"))
		return
	}

	snapshot := domain.Ticket{
		TenantID:     rc.TenantID,
		UserID:       rc.UserID,
		TenantRoles:  rc.Roles,
		Departments:  departments,
		Plan:         c.GetHeader(headerPlan),
		FeatureFlags: splitHeaderList(c.GetHeader(headerFeatureFlags)),
		IssuedAt:     time.Now().UTC(),
	}

	token, ttl, err := h.tickets.Mint(c.Request.Context(), snapshot)
	switch {
	case errors.Is(err, usecase.ErrRateLimited):
		recordTicketMint("rate_limited")
		abortWithProblem(c, problem.NewRateLimitError("ticket mint rate limit exceeded"))
		return
	case err != nil:
		recordTicketMint("valkey_unavailable")
		abortWithProblem(c, problem.NewServiceUnavailableError("ticket store unavailable").WithCause(err))
		return
	}

	recordTicketMint("ok")
	c.JSON(http.StatusCreated, gin.H{
		"ticket":     token,
		"expires_in": int(ttl.Seconds()),
	})
}

func recordTicketMint(result string) {
	if observability.TicketsMintedTotal != nil {
		observability.TicketsMintedTotal.WithLabelValues(result).Inc()
	}
}

func splitHeaderList(raw string) []string {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func canonicalIdentity(tenantID, userID string, departments []domain.DepartmentRole) bool {
	if !domain.IsCanonicalID(tenantID) || !domain.IsCanonicalID(userID) {
		return false
	}
	for _, d := range departments {
		if !domain.IsCanonicalID(d.DepartmentID) {
			return false
		}
	}
	return true
}

func splitDepartments(raw string) []domain.DepartmentRole {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]domain.DepartmentRole, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		deptID, role, found := strings.Cut(p, ":")
		if !found || deptID == "" {
			continue
		}
		out = append(out, domain.DepartmentRole{DepartmentID: deptID, Role: role})
	}
	return out
}

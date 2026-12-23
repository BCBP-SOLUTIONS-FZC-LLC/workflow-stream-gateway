package http

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"
)

var (
	typeInvalidPayload        = problem.MustType(problemDomain, "invalid-payload", titleInvalidPayload, http.StatusBadRequest, codeInvalidPayload)
	typeConnectionCapExceeded = problem.MustType(problemDomain, "connection-cap-exceeded", titleConnectionCapExceeded, http.StatusTooManyRequests, codeConnectionCapExceeded)
	typeIngestFailed          = problem.MustType(problemDomain, "ingest-failed", titleIngestFailed, http.StatusBadGateway, codeIngestFailed)
)

func abortWithProblem(c *gin.Context, err *problem.Error) {
	gincommon.AbortWithProblem(c, err)
}

func abortWithBindingError(c *gin.Context, err error) {
	gincommon.AbortWithProblem(c, gincommon.BindingError(err))
}

func abortWithEnvelopeError(c *gin.Context, err error) {
	refusal := gincommon.BindingError(err)
	if missing, ok := errors.AsType[*events.EnvelopeFieldError](err); ok {
		refusal = refusal.WithFields(problem.FieldError{Field: missing.Field, Message: "is required"})
	}
	abortWithProblem(c, refusal)
}

func abortRouteNotFound(c *gin.Context) {
	abortWithProblem(c, problem.NewNotFoundError(detailRouteNotFound).WithCode(codeRouteNotFound))
}

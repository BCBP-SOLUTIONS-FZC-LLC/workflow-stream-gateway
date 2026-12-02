package http

import (
	"net/http"

	"github.com/gin-gonic/gin"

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

func abortRouteNotFound(c *gin.Context) {
	abortWithProblem(c, problem.NewNotFoundError(detailRouteNotFound).WithCode(codeRouteNotFound))
}

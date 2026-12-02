package http

const (
	problemDomain = "stream-gateway"

	codeInvalidPayload        = "INVALID_PAYLOAD"
	codeConnectionCapExceeded = "CONNECTION_CAP_EXCEEDED"
	codeIngestFailed          = "INGEST_FAILED"
	codeRouteNotFound         = "ROUTE_NOT_FOUND"

	titleInvalidPayload        = "Invalid Payload"
	titleConnectionCapExceeded = "Connection Cap Exceeded"
	titleIngestFailed          = "Ingest Failed"

	detailRouteNotFound   = "No route matches the request path."
	detailInvalidPayload  = "the event payload does not match the schema of its type"
	detailUndecodableData = "the event data is not a schema-registry frame of plain JSON"
)

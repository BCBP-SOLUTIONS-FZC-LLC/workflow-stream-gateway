# Liveness, readiness and unmatched routes.

GET {{host}}/healthz
HTTP 200

GET {{host}}/readyz
HTTP 200

GET {{host}}/api/v1/nowhere
HTTP 404
[Asserts]
header "Content-Type" contains "application/problem+json"
jsonpath "$.errorCode" == "ROUTE_NOT_FOUND"
jsonpath "$.type" == "https://errors.company.com/platform/not-found"
jsonpath "$.status" == 404
jsonpath "$.instance" == "/api/v1/nowhere"
jsonpath "$.traceId" exists
jsonpath "$.code" not exists
jsonpath "$.request_id" not exists

# An encoded slash reaches no handler.
POST {{host}}/api/v1/internal%2Fevents
x-user-id: iam-system
x-tenant-roles: iam-system
{}
HTTP 404
[Asserts]
jsonpath "$.errorCode" == "ROUTE_NOT_FOUND"
jsonpath "$.detail" == "No route matches the request path."

DELETE {{host}}/api/v1/stream/tickets
HTTP 405
[Asserts]
header "Content-Type" contains "application/problem+json"
header "Allow" == "POST"
jsonpath "$.errorCode" == "METHOD_NOT_ALLOWED"

package errcode

var (
	// InvalidParams means the request payload or query string failed validation.
	InvalidParams = newError(1001, "INVALID_PARAMS")
	// Unauthorized means authentication is required or invalid.
	Unauthorized = newError(1002, "UNAUTHORIZED")
	// PermissionDenied means the caller is authenticated but not allowed.
	PermissionDenied = newError(1003, "PERMISSION_DENIED")
	// TooManyRequests means the request was blocked by rate limiting.
	TooManyRequests = newError(1004, "TOO_MANY_REQUESTS")
	// RequestTimeout means request processing exceeded the configured deadline.
	RequestTimeout = newError(1005, "REQUEST_TIMEOUT")

	// InternalError is the fallback for unexpected server-side errors.
	InternalError = newError(9001, "INTERNAL_ERROR")
	// DatabaseError wraps persistence failures exposed by services.
	DatabaseError = newError(9002, "DATABASE_ERROR")
	// QueueUnavailable means async task publishing was requested but not configured.
	QueueUnavailable = newError(9003, "QUEUE_UNAVAILABLE")
	// QueueError wraps async task publishing failures exposed by services.
	QueueError = newError(9004, "QUEUE_ERROR")

	// IdempotencyKeyInvalid means the caller-provided request ID is malformed.
	IdempotencyKeyInvalid = newError(2001, "IDEMPOTENCY_KEY_INVALID")
	// IdempotencyKeyMissing means a request ID is required but was not supplied.
	IdempotencyKeyMissing = newError(2002, "IDEMPOTENCY_KEY_MISSING")
	// IdempotencyKeyExpired means the request ID lived past its validity window.
	IdempotencyKeyExpired = newError(2003, "IDEMPOTENCY_KEY_EXPIRED")
	// TaskNotFound means no task exists for the supplied request ID.
	TaskNotFound = newError(2004, "TASK_NOT_FOUND")
	// ServiceUnavailable means the process is shutting down and rejects new work.
	ServiceUnavailable = newError(2005, "SERVICE_UNAVAILABLE")
)

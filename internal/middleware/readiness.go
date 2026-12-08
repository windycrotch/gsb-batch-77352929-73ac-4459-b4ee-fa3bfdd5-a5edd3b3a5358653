package middleware

import (
	"github.com/gin-gonic/gin"

	"github.com/arixbit/ginblade/internal/errcode"
	"github.com/arixbit/ginblade/pkg/response"
)

// readinessGate is the capability a shutdown gate must provide. It matches
// lifecycle.Gate so the middleware stays free of concrete wiring.
type readinessGate interface {
	Accept() bool
}

// RejectWhenShuttingDown blocks requests once the process has started graceful
// shutdown, returning the recognizable SERVICE_UNAVAILABLE business error
// instead of letting a request race the closing listeners.
func RejectWhenShuttingDown(gate readinessGate) gin.HandlerFunc {
	return func(c *gin.Context) {
		if gate != nil && !gate.Accept() {
			response.WriteError(c, errcode.ServiceUnavailable)
			c.Abort()
			return
		}
		c.Next()
	}
}

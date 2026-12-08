package ginboot

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// Observability for the coordinated lifecycle.
//
// The worker and trigger manifests describe what could run; this endpoint
// describes what is happening to work while the process stops — the rejected
// triggers, the per-outcome terminal counts, the overlap skips. "An
// observable terminal state" needs somewhere to observe it, and a JSON endpoint
// beside the existing manifests means the same access controls apply.
const defaultLifecyclePath = "/_ginboot/lifecycle"

// registerLifecycleEndpoint mounts the read-only lifecycle snapshot. It shares
// the manifest access settings: public by default, token-gated or disabled with
// the same environment variables the worker manifest uses.
func (s *Server) registerLifecycleEndpoint() {
	access, token, serve := manifestAccess("the lifecycle endpoint")
	if !serve {
		return
	}

	path := manifestPath("", defaultLifecyclePath)
	s.engine.GET(path, func(c *gin.Context) {
		if !authorizeManifest(c, access, token) {
			return
		}
		coord := s.sharedCoordinator()
		if coord == nil {
			c.JSON(http.StatusOK, gin.H{"active": 0})
			return
		}
		c.JSON(http.StatusOK, s.lifecycleSnapshot())
	})
}

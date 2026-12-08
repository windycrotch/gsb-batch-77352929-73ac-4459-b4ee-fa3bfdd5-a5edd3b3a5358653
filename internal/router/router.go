package router

import (
	"github.com/gin-gonic/gin"

	"github.com/arixbit/ginblade/internal/handler"
	"github.com/arixbit/ginblade/internal/lifecycle"
	"github.com/arixbit/ginblade/internal/middleware"
)

// Dependencies collects handlers and middleware needed during route registration.
type Dependencies struct {
	Auth         *handler.AuthHandler
	AuthRequired gin.HandlerFunc
	Example      *handler.ExampleHandler
	Task         *handler.TaskHandler
	Gate         *lifecycle.Gate
}

// RegisterRoutes registers API routes under the given router group.
func RegisterRoutes(r *gin.RouterGroup, deps Dependencies) error {
	registerAuthRoutes(r, deps)
	registerExampleRoutes(r, deps)
	registerTaskRoutes(r, deps)
	return nil
}

func registerAuthRoutes(r *gin.RouterGroup, deps Dependencies) {
	if deps.Auth == nil {
		return
	}

	authRoutes := r.Group("/auth")
	authRoutes.POST("/token", deps.Auth.CreateToken)
	if deps.AuthRequired != nil {
		authRoutes.GET("/me", deps.AuthRequired, deps.Auth.Me)
	}
}

func registerExampleRoutes(r *gin.RouterGroup, deps Dependencies) {
	if deps.Example == nil {
		return
	}

	examples := r.Group("/examples")
	examples.GET("", deps.Example.List)
	examples.POST("", deps.Example.Create)
	examples.POST("/tasks", deps.Example.EnqueueTask)
}

func registerTaskRoutes(r *gin.RouterGroup, deps Dependencies) {
	if deps.Task == nil {
		return
	}

	tasks := r.Group("/tasks")
	// New submissions are rejected with a recognizable error once shutdown
	// begins; status lookups stay available so clients can observe terminal
	// states during and after the shutdown window.
	tasks.POST("", middleware.RejectWhenShuttingDown(deps.Gate), deps.Task.Submit)
	tasks.GET("/:request_id", deps.Task.Get)
}

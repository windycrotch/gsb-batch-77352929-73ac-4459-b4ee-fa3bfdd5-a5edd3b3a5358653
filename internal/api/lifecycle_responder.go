package api

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/srl-labs/clab-api-server/internal/models"
)

// respondLifecycleJSON writes the non-streaming response of a lifecycle
// operation, with or without captured logs. Failures carry the status and
// stable code the streaming path puts in its terminal error event, so the two
// response shapes report the same failure the same way.
func respondLifecycleJSON(c *gin.Context, run func() error, successMessage string, includeLogs bool) {
	if !includeLogs {
		if err := run(); err != nil {
			status, code := classifyLifecycleError(err)
			c.JSON(status, models.ErrorResponse{Code: code, Error: err.Error()})
			return
		}
		c.JSON(http.StatusOK, models.GenericSuccessResponse{Message: successMessage})
		return
	}

	logs, err := captureLifecycleLogs(run)
	if err != nil {
		status, code := classifyLifecycleError(err)
		c.JSON(status, gin.H{
			"error": err.Error(),
			"code":  code,
			"logs":  logs,
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"message": successMessage,
		"logs":    logs,
	})
}

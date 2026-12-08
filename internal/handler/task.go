package handler

import (
	"github.com/gin-gonic/gin"

	"github.com/arixbit/ginblade/internal/service"
	"github.com/arixbit/ginblade/pkg/response"
)

// TaskHandler handles idempotent task submission and status lookup.
type TaskHandler struct {
	svc *service.TaskService
}

// NewTaskHandler creates a TaskHandler.
func NewTaskHandler(svc *service.TaskService) *TaskHandler {
	return &TaskHandler{svc: svc}
}

// Submit handles POST /api/v1/tasks.
func (h *TaskHandler) Submit(c *gin.Context) {
	var req service.SubmitTaskReq
	if err := c.ShouldBindJSON(&req); err != nil {
		response.WriteValidationError(c, err)
		return
	}

	res, err := h.svc.SubmitTask(c.Request.Context(), &req)
	if err != nil {
		response.WriteError(c, err)
		return
	}
	response.WriteSuccess(c, res)
}

// Get handles GET /api/v1/tasks/:request_id.
func (h *TaskHandler) Get(c *gin.Context) {
	requestID := c.Param("request_id")

	view, err := h.svc.GetTask(c.Request.Context(), requestID)
	if err != nil {
		response.WriteError(c, err)
		return
	}
	response.WriteSuccess(c, view)
}

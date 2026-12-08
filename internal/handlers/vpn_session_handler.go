package handlers

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/dto"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/services"
)

// VpnSessionHandler handles VPN session related requests
type VpnSessionHandler struct {
	sessionService *services.VpnSessionService
	statsService   *services.VpnTrafficStatsService
}

// NewVpnSessionHandler creates a new VPN session handler
func NewVpnSessionHandler() *VpnSessionHandler {
	return &VpnSessionHandler{
		sessionService: services.NewVpnSessionService(),
		statsService:   services.NewVpnTrafficStatsService(),
	}
}

// sessionLifecycleHTTPError maps the convergent session service errors to
// stable HTTP status codes. Both the JWT and VPN-token reporting endpoints
// use it so the VPN server can distinguish "bad report, do not retry blindly"
// (400) from "session unknown" (404) and transient storage failures (500).
func sessionLifecycleHTTPError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, services.ErrSessionNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "Session not found"})
	case errors.Is(err, services.ErrInvalidDisconnectTime),
		errors.Is(err, services.ErrInvalidSessionReport):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to process session report"})
	}
}

// parsePagination parses page/page_size query parameters with safe defaults
// and the same bounds enforced by the service layer.
func parsePagination(c *gin.Context) (page, pageSize int) {
	page = 1
	pageSize = 20
	if v := c.Query("page"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			page = n
		}
	}
	if v := c.Query("page_size"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			pageSize = n
		}
	}
	if pageSize > 100 {
		pageSize = 100
	}
	return page, pageSize
}

// List godoc
// @Summary      List VPN sessions
// @Description  Get a paginated list of VPN sessions (ADMIN only)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Param        user_id    query    string  false  "Filter by user ID"
// @Param        vpn_ip     query    string  false  "Filter by VPN IP"
// @Param        is_active  query    bool    false  "Filter by active status"
// @Param        start_date query    string  false  "Filter by start date (RFC3339)"
// @Param        end_date   query    string  false  "Filter by end date (RFC3339)"
// @Param        page       query    int     false  "Page number"     default(1)
// @Param        page_size  query    int     false  "Page size"       default(20)
// @Success      200        {object} dto.VpnSessionListResponse
// @Failure      400        {object} map[string]string
// @Failure      401        {object} map[string]string
// @Failure      403        {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/sessions [get]
func (h *VpnSessionHandler) List(c *gin.Context) {
	var filter dto.VpnSessionFilter
	if err := c.ShouldBindQuery(&filter); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	sessions, total, err := h.sessionService.List(&filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch sessions"})
		return
	}

	pageSize := filter.PageSize
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	page := filter.Page
	if page < 1 {
		page = 1
	}

	c.JSON(http.StatusOK, dto.VpnSessionListResponse{
		Sessions:   dto.ToVpnSessionResponseList(sessions),
		Total:      total,
		Page:       page,
		PageSize:   pageSize,
		TotalPages: services.CalculateTotalPages(total, pageSize),
	})
}

// Get godoc
// @Summary      Get VPN session
// @Description  Get a VPN session by ID (ADMIN only)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Param        id   path     string  true  "Session ID"
// @Success      200  {object} dto.VpnSessionResponse
// @Failure      400  {object} map[string]string
// @Failure      401  {object} map[string]string
// @Failure      403  {object} map[string]string
// @Failure      404  {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/sessions/{id} [get]
func (h *VpnSessionHandler) Get(c *gin.Context) {
	idStr := c.Param("id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid session ID"})
		return
	}

	session, err := h.sessionService.GetByID(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Session not found"})
		return
	}

	c.JSON(http.StatusOK, dto.ToVpnSessionResponse(session))
}

// Create godoc
// @Summary      Create VPN session
// @Description  Create a new VPN session (called by VPN server)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Param        session  body     dto.CreateVpnSessionRequest  true  "Session data"
// @Success      201      {object} dto.VpnSessionResponse
// @Failure      400      {object} map[string]string
// @Failure      401      {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/sessions [post]
func (h *VpnSessionHandler) Create(c *gin.Context) {
	var req dto.CreateVpnSessionRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	session, err := h.sessionService.Create(&req)
	if err != nil {
		if errors.Is(err, services.ErrInvalidSessionReport) {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to create session"})
		return
	}

	// The service is idempotent: a duplicate/late connect report returns the
	// canonical first session. The response body is the same either way; the
	// create endpoint keeps 201 for compatibility with the VPN server scripts.
	c.JSON(http.StatusCreated, dto.ToVpnSessionResponse(session))
}

// Disconnect godoc
// @Summary      Disconnect VPN session
// @Description  Update a VPN session with disconnect info (called by VPN server)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Param        id       path     string                       true  "Session ID"
// @Param        session  body     dto.UpdateVpnSessionRequest  true  "Disconnect data"
// @Success      200      {object} dto.VpnSessionResponse
// @Failure      400      {object} map[string]string
// @Failure      401      {object} map[string]string
// @Failure      404      {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/sessions/{id}/disconnect [put]
func (h *VpnSessionHandler) Disconnect(c *gin.Context) {
	idStr := c.Param("id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid session ID"})
		return
	}

	var req dto.UpdateVpnSessionRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	session, err := h.sessionService.Disconnect(id, &req)
	if err != nil {
		sessionLifecycleHTTPError(c, err)
		return
	}

	c.JSON(http.StatusOK, dto.ToVpnSessionResponse(session))
}

// GetActive godoc
// @Summary      Get active VPN sessions
// @Description  Get all currently active VPN sessions (ADMIN only)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Success      200  {object} []dto.VpnSessionResponse
// @Failure      401  {object} map[string]string
// @Failure      403  {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/sessions/active [get]
func (h *VpnSessionHandler) GetActive(c *gin.Context) {
	sessions, err := h.sessionService.GetActiveSessions()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch active sessions"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"sessions": dto.ToVpnSessionResponseList(sessions)})
}

// GetStats godoc
// @Summary      Get VPN usage statistics
// @Description  Get aggregated VPN usage statistics (ADMIN only)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Success      200  {object} dto.VpnUsageStats
// @Failure      401  {object} map[string]string
// @Failure      403  {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/stats [get]
func (h *VpnSessionHandler) GetStats(c *gin.Context) {
	stats, err := h.sessionService.GetUsageStats()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch stats"})
		return
	}

	c.JSON(http.StatusOK, stats)
}

// GetUserStats godoc
// @Summary      Get VPN usage statistics per user
// @Description  Get VPN usage statistics aggregated per user (ADMIN only)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Param        page       query    int     false  "Page number"     default(1)
// @Param        page_size  query    int     false  "Page size"       default(20)
// @Success      200        {object} map[string]interface{}
// @Failure      401        {object} map[string]string
// @Failure      403        {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/stats/users [get]
func (h *VpnSessionHandler) GetUserStats(c *gin.Context) {
	page, pageSize := parsePagination(c)

	stats, total, err := h.sessionService.GetUserUsageStats(page, pageSize)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch user stats"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"users":       stats,
		"total":       total,
		"page":        page,
		"page_size":   pageSize,
		"total_pages": services.CalculateTotalPages(total, pageSize),
	})
}

// CreateTrafficStats godoc
// @Summary      Create traffic stats
// @Description  Create a new traffic stats entry (called by VPN server)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Param        stats  body     dto.CreateVpnTrafficStatsRequest  true  "Stats data"
// @Success      201    {object} dto.VpnTrafficStatsResponse
// @Failure      400    {object} map[string]string
// @Failure      401    {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/traffic-stats [post]
func (h *VpnSessionHandler) CreateTrafficStats(c *gin.Context) {
	var req dto.CreateVpnTrafficStatsRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	stats, err := h.statsService.Create(&req)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to create traffic stats"})
		return
	}

	c.JSON(http.StatusCreated, dto.ToVpnTrafficStatsResponse(stats))
}

// ListTrafficStats godoc
// @Summary      List traffic stats
// @Description  Get a paginated list of traffic stats (ADMIN only)
// @Tags         vpn-sessions
// @Accept       json
// @Produce      json
// @Param        session_id  query    string  false  "Filter by session ID"
// @Param        start_date  query    string  false  "Filter by start date (RFC3339)"
// @Param        end_date    query    string  false  "Filter by end date (RFC3339)"
// @Param        page        query    int     false  "Page number"     default(1)
// @Param        page_size   query    int     false  "Page size"       default(20)
// @Success      200         {object} dto.VpnTrafficStatsListResponse
// @Failure      400         {object} map[string]string
// @Failure      401         {object} map[string]string
// @Failure      403         {object} map[string]string
// @Security     BearerAuth
// @Router       /api/v1/vpn/traffic-stats [get]
func (h *VpnSessionHandler) ListTrafficStats(c *gin.Context) {
	var filter dto.VpnTrafficStatsFilter
	if err := c.ShouldBindQuery(&filter); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	stats, total, err := h.statsService.List(&filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch traffic stats"})
		return
	}

	pageSize := filter.PageSize
	if pageSize < 1 {
		pageSize = 20
	}

	c.JSON(http.StatusOK, dto.VpnTrafficStatsListResponse{
		Stats:      dto.ToVpnTrafficStatsResponseList(stats),
		Total:      total,
		Page:       filter.Page,
		PageSize:   pageSize,
		TotalPages: services.CalculateTotalPages(total, pageSize),
	})
}

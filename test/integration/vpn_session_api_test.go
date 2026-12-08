package integration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/config"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/dto"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/handlers"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/middleware"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/models"
	"github.com/tldr-it-stepankutaj/openvpn-mng/test/testutil"
)

const sessionTestJWTSecret = "test-secret-key-for-testing-minimum-32-chars"

// setupSessionRouter wires the REAL session handlers and middleware onto a
// minimal router that exposes exactly the entrypoints named in the task
// contract: the JWT-protected /api/v1/vpn/sessions* surface and the
// X-VPN-Token /api/v1/vpn-auth/sessions* surface.
func setupSessionRouter(t *testing.T, vpnToken string) (*gin.Engine, string) {
	t.Helper()
	db := testutil.SetupTestDB(t)
	t.Cleanup(func() { testutil.CleanupTestDB(t, db) })

	cfg := &config.AuthConfig{JWTSecret: sessionTestJWTSecret, TokenExpiry: 24, SessionExpiry: 24}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(gin.Recovery())

	authHandler := handlers.NewAuthHandler(cfg, nil)
	r.POST("/api/v1/auth/login", authHandler.Login)

	sessionHandler := handlers.NewVpnSessionHandler()
	protected := r.Group("/api/v1")
	protected.Use(middleware.AuthMiddleware(cfg, nil))
	{
		protected.POST("/vpn/sessions", sessionHandler.Create)
		protected.PUT("/vpn/sessions/:id/disconnect", sessionHandler.Disconnect)

		admin := protected.Group("/vpn")
		admin.Use(middleware.RequireAdmin())
		{
			admin.GET("/sessions", sessionHandler.List)
			admin.GET("/sessions/active", sessionHandler.GetActive)
			admin.GET("/stats", sessionHandler.GetStats)
			admin.GET("/stats/users", sessionHandler.GetUserStats)
		}
	}

	if vpnToken != "" {
		vpnAuthHandler := handlers.NewVpnAuthHandler()
		vpnAuth := r.Group("/api/v1/vpn-auth")
		vpnAuth.Use(middleware.VpnTokenAuth(vpnToken))
		{
			vpnAuth.POST("/sessions", vpnAuthHandler.CreateSession)
			vpnAuth.PUT("/sessions/:id/disconnect", vpnAuthHandler.DisconnectSession)
		}
	}

	adminUser := testutil.CreateTestUserWithName(t, models.RoleAdmin, "sessionadmin")
	token := loginForSessionTest(t, r, adminUser.Username)
	return r, token
}

func loginForSessionTest(t *testing.T, r *gin.Engine, username string) string {
	t.Helper()
	body, _ := json.Marshal(dto.LoginRequest{Username: username, Password: "testpassword123"})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, "login failed: %s", w.Body.String())
	var loginResp dto.LoginResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &loginResp))
	require.NotEmpty(t, loginResp.Token)
	return loginResp.Token
}

func doSessionJSON(t *testing.T, r *gin.Engine, method, path, token, vpnToken string, payload interface{}) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	if payload != nil {
		require.NoError(t, json.NewEncoder(&body).Encode(payload))
	}
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(method, path, &body)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if vpnToken != "" {
		req.Header.Set(middleware.VpnTokenHeader, vpnToken)
	}
	r.ServeHTTP(w, req)
	return w
}

func decodeSessionResponse(t *testing.T, w *httptest.ResponseRecorder) dto.VpnSessionResponse {
	t.Helper()
	var resp dto.VpnSessionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp), "body: %s", w.Body.String())
	return resp
}

// TestVpnSession_API_JWTSurface verifies A1/A2/A3/A7 through the
// /api/v1/vpn/sessions endpoints used by service accounts and the admin UI.
func TestVpnSession_API_JWTSurface(t *testing.T) {
	r, adminToken := setupSessionRouter(t, "")
	user := testutil.CreateTestRegularUser(t)

	connectedAt := time.Now().Add(-2 * time.Hour).UTC().Truncate(time.Second)
	connectBody := map[string]interface{}{
		"user_id":      user.ID.String(),
		"vpn_ip":       "10.8.0.101",
		"client_ip":    "203.0.113.101",
		"connected_at": connectedAt.Format(time.RFC3339Nano),
	}

	// A1: two connect reports -> same session id, 201 both times.
	w1 := doSessionJSON(t, r, http.MethodPost, "/api/v1/vpn/sessions", adminToken, "", connectBody)
	require.Equal(t, http.StatusCreated, w1.Code, w1.Body.String())
	s1 := decodeSessionResponse(t, w1)

	w2 := doSessionJSON(t, r, http.MethodPost, "/api/v1/vpn/sessions", adminToken, "", connectBody)
	require.Equal(t, http.StatusCreated, w2.Code, w2.Body.String())
	s2 := decodeSessionResponse(t, w2)
	assert.Equal(t, s1.ID, s2.ID)

	// Active list shows exactly one session for this user.
	wActive := doSessionJSON(t, r, http.MethodGet, "/api/v1/vpn/sessions/active", adminToken, "", nil)
	require.Equal(t, http.StatusOK, wActive.Code, wActive.Body.String())
	var activeResp struct {
		Sessions []dto.VpnSessionResponse `json:"sessions"`
	}
	require.NoError(t, json.Unmarshal(wActive.Body.Bytes(), &activeResp))
	var mine []dto.VpnSessionResponse
	for _, s := range activeResp.Sessions {
		if s.UserID == user.ID {
			mine = append(mine, s)
		}
	}
	require.Len(t, mine, 1)
	assert.Equal(t, s1.ID, mine[0].ID)
	assert.True(t, mine[0].IsActive)

	// A3: disconnect timestamp before connect -> 400 and session stays active.
	badDisc := map[string]interface{}{
		"disconnected_at": connectedAt.Add(-time.Hour).Format(time.RFC3339Nano),
		"bytes_received":  999,
		"bytes_sent":      999,
	}
	wBad := doSessionJSON(t, r, http.MethodPut,
		fmt.Sprintf("/api/v1/vpn/sessions/%s/disconnect", s1.ID), adminToken, "", badDisc)
	assert.Equal(t, http.StatusBadRequest, wBad.Code, wBad.Body.String())

	wActive2 := doSessionJSON(t, r, http.MethodGet, "/api/v1/vpn/sessions/active", adminToken, "", nil)
	require.Equal(t, http.StatusOK, wActive2.Code)
	require.NoError(t, json.Unmarshal(wActive2.Body.Bytes(), &activeResp))
	foundActive := false
	for _, s := range activeResp.Sessions {
		if s.ID == s1.ID {
			foundActive = true
			assert.True(t, s.IsActive)
			assert.Equal(t, int64(0), s.BytesReceived)
		}
	}
	assert.True(t, foundActive, "rejected disconnect must leave the session active")

	// A2 + A7: first legal disconnect, then a repeated report with different
	// bytes; the final response carries the last legal values and the user
	// usage aggregation counts the session exactly once.
	disc1 := map[string]interface{}{
		"disconnected_at":   connectedAt.Add(2 * time.Hour).Format(time.RFC3339Nano),
		"bytes_received":    1000,
		"bytes_sent":        500,
		"disconnect_reason": "USER_REQUEST",
	}
	wD1 := doSessionJSON(t, r, http.MethodPut,
		fmt.Sprintf("/api/v1/vpn/sessions/%s/disconnect", s1.ID), adminToken, "", disc1)
	require.Equal(t, http.StatusOK, wD1.Code, wD1.Body.String())
	d1 := decodeSessionResponse(t, wD1)
	assert.Equal(t, int64(1000), d1.BytesReceived)

	disc2 := map[string]interface{}{
		"disconnected_at":   connectedAt.Add(3 * time.Hour).Format(time.RFC3339Nano),
		"bytes_received":    2000,
		"bytes_sent":        900,
		"disconnect_reason": "TIMEOUT",
	}
	wD2 := doSessionJSON(t, r, http.MethodPut,
		fmt.Sprintf("/api/v1/vpn/sessions/%s/disconnect", s1.ID), adminToken, "", disc2)
	require.Equal(t, http.StatusOK, wD2.Code, wD2.Body.String())
	d2 := decodeSessionResponse(t, wD2)
	assert.Equal(t, int64(2000), d2.BytesReceived)
	assert.Equal(t, int64(900), d2.BytesSent)
	assert.Equal(t, models.DisconnectReasonTimeout, *d2.DisconnectReason)
	assert.False(t, d2.IsActive)

	// Repeated identical report (A7) must not change anything or add rows.
	wD3 := doSessionJSON(t, r, http.MethodPut,
		fmt.Sprintf("/api/v1/vpn/sessions/%s/disconnect", s1.ID), adminToken, "", disc2)
	require.Equal(t, http.StatusOK, wD3.Code)
	d3 := decodeSessionResponse(t, wD3)
	assert.Equal(t, int64(2000), d3.BytesReceived)
	assert.Equal(t, int64(900), d3.BytesSent)

	// Active list no longer contains the session.
	wActive3 := doSessionJSON(t, r, http.MethodGet, "/api/v1/vpn/sessions/active", adminToken, "", nil)
	require.Equal(t, http.StatusOK, wActive3.Code)
	var activeFinal struct {
		Sessions []dto.VpnSessionResponse `json:"sessions"`
	}
	require.NoError(t, json.Unmarshal(wActive3.Body.Bytes(), &activeFinal))
	for _, s := range activeFinal.Sessions {
		assert.NotEqual(t, s1.ID, s.ID)
	}

	// User usage stats reflect the final counters exactly once.
	wStats := doSessionJSON(t, r, http.MethodGet, "/api/v1/vpn/stats/users?page=1&page_size=100", adminToken, "", nil)
	require.Equal(t, http.StatusOK, wStats.Code, wStats.Body.String())
	var userStatsResp struct {
		Users []dto.UserVpnUsageResponse `json:"users"`
		Total int64                      `json:"total"`
	}
	require.NoError(t, json.Unmarshal(wStats.Body.Bytes(), &userStatsResp))
	var usage *dto.UserVpnUsageResponse
	for i := range userStatsResp.Users {
		if userStatsResp.Users[i].UserID == user.ID {
			usage = &userStatsResp.Users[i]
		}
	}
	require.NotNil(t, usage, "user missing from usage stats")
	assert.Equal(t, int64(1), usage.TotalSessions)
	assert.Equal(t, int64(2000), usage.TotalBytesReceived)
	assert.Equal(t, int64(900), usage.TotalBytesSent)

	// The broken pagination parsing must now honor page_size (50 users fixture
	// is not in this test; here page_size=100 returns the single user).
	assert.Equal(t, 1, len(userStatsResp.Users))
}

// TestVpnSession_API_VpnTokenSurface verifies the OpenVPN-server token
// endpoints enforce the token and apply the same idempotent lifecycle.
func TestVpnSession_API_VpnTokenSurface(t *testing.T) {
	const vpnToken = "test-vpn-token-secret-value"
	r, _ := setupSessionRouter(t, vpnToken)
	user := testutil.CreateTestRegularUser(t)

	connectBody := map[string]interface{}{
		"user_id":      user.ID.String(),
		"vpn_ip":       "10.8.0.201",
		"client_ip":    "203.0.113.201",
		"connected_at": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano),
	}

	// Missing / wrong token -> 401.
	wNoToken := doSessionJSON(t, r, http.MethodPost, "/api/v1/vpn-auth/sessions", "", "", connectBody)
	assert.Equal(t, http.StatusUnauthorized, wNoToken.Code)
	wBadToken := doSessionJSON(t, r, http.MethodPost, "/api/v1/vpn-auth/sessions", "", "wrong-token", connectBody)
	assert.Equal(t, http.StatusUnauthorized, wBadToken.Code)

	// Correct token -> create.
	wCreate := doSessionJSON(t, r, http.MethodPost, "/api/v1/vpn-auth/sessions", "", vpnToken, connectBody)
	require.Equal(t, http.StatusCreated, wCreate.Code, wCreate.Body.String())
	sess := decodeSessionResponse(t, wCreate)

	discBody := map[string]interface{}{
		"disconnected_at":   time.Now().Format(time.RFC3339Nano),
		"bytes_received":    5000,
		"bytes_sent":        2500,
		"disconnect_reason": "SERVER_SHUTDOWN",
	}
	wDisc := doSessionJSON(t, r, http.MethodPut,
		fmt.Sprintf("/api/v1/vpn-auth/sessions/%s/disconnect", sess.ID), "", vpnToken, discBody)
	require.Equal(t, http.StatusOK, wDisc.Code, wDisc.Body.String())
	disc := decodeSessionResponse(t, wDisc)
	assert.Equal(t, int64(5000), disc.BytesReceived)
	assert.False(t, disc.IsActive)

	// Duplicate disconnect is idempotent and stays 200.
	wDisc2 := doSessionJSON(t, r, http.MethodPut,
		fmt.Sprintf("/api/v1/vpn-auth/sessions/%s/disconnect", sess.ID), "", vpnToken, discBody)
	require.Equal(t, http.StatusOK, wDisc2.Code)
	disc2 := decodeSessionResponse(t, wDisc2)
	assert.Equal(t, disc.ID, disc2.ID)
	assert.Equal(t, int64(5000), disc2.BytesReceived)

	// Pre-connect disconnect -> 400 on this surface too.
	bad := map[string]interface{}{
		"disconnected_at": time.Now().Add(-2 * time.Hour).Format(time.RFC3339Nano),
		"bytes_received":  1,
	}
	wBad := doSessionJSON(t, r, http.MethodPut,
		fmt.Sprintf("/api/v1/vpn-auth/sessions/%s/disconnect", sess.ID), "", vpnToken, bad)
	assert.Equal(t, http.StatusBadRequest, wBad.Code)

	// Unknown session -> 404.
	w404 := doSessionJSON(t, r, http.MethodPut,
		fmt.Sprintf("/api/v1/vpn-auth/sessions/%s/disconnect", uuid.New()), "", vpnToken, discBody)
	assert.Equal(t, http.StatusNotFound, w404.Code)
}

// TestVpnSession_API_PerformanceBudgetThreeRounds exercises the real HTTP
// management endpoints with the 200-session/50-user fixture and checks P95
// <= 300ms across three rounds end-to-end (gin + JWT + handler + DB).
func TestVpnSession_API_PerformanceBudgetThreeRounds(t *testing.T) {
	r, adminToken := setupSessionRouter(t, "")

	// Seed 50 users x 4 sessions = 200 through the test DB handle.
	db := testutil.TestDB
	const users = 50
	now := time.Now()
	for i := 0; i < users; i++ {
		u := testutil.CreateTestUserWithName(t, models.RoleUser,
			fmt.Sprintf("perfapi_%02d_%s", i, uuid.NewString()[:6]))
		for j := 0; j < 4; j++ {
			connected := now.Add(-time.Duration(24*(j+1)+i) * time.Hour)
			s := models.VpnSession{
				ID: uuid.New(), UserID: u.ID,
				VpnIP: fmt.Sprintf("10.8.2.%d", i+1), ClientIP: fmt.Sprintf("203.0.2.%d", j),
				ConnectedAt: connected, CreatedAt: connected,
				BytesReceived: int64((i + 1) * (j + 1) * 1000),
				BytesSent:     int64((i + 1) * (j + 1) * 500),
			}
			if j < 3 {
				disc := connected.Add(time.Duration(j+1) * time.Hour)
				s.DisconnectedAt = &disc
				reason := models.DisconnectReasonUserRequest
				s.DisconnectReason = &reason
			}
			require.NoError(t, db.Create(&s).Error)
		}
	}

	// Warmup.
	for i := 0; i < 10; i++ {
		w := doSessionJSON(t, r, http.MethodGet, "/api/v1/vpn/sessions?page=1&page_size=100", adminToken, "", nil)
		require.Equal(t, http.StatusOK, w.Code)
		w = doSessionJSON(t, r, http.MethodGet, "/api/v1/vpn/stats/users?page=1&page_size=100", adminToken, "", nil)
		require.Equal(t, http.StatusOK, w.Code)
	}

	percentile := func(ds []time.Duration) time.Duration {
		sorted := append([]time.Duration(nil), ds...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
		idx := int(math.Ceil(0.95*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		return sorted[idx]
	}

	const calls = 60
	var listP95, userP95 [3]time.Duration
	for round := 0; round < 3; round++ {
		listLat := make([]time.Duration, 0, calls)
		userLat := make([]time.Duration, 0, calls)
		for i := 0; i < calls; i++ {
			start := time.Now()
			w := doSessionJSON(t, r, http.MethodGet, "/api/v1/vpn/sessions?page=1&page_size=100", adminToken, "", nil)
			listLat = append(listLat, time.Since(start))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			start = time.Now()
			w = doSessionJSON(t, r, http.MethodGet, "/api/v1/vpn/stats/users?page=1&page_size=100", adminToken, "", nil)
			userLat = append(userLat, time.Since(start))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		}
		listP95[round] = percentile(listLat)
		userP95[round] = percentile(userLat)
		t.Logf("HTTP round %d/3 list P95=%v user-stats P95=%v", round+1, listP95[round], userP95[round])
		assert.LessOrEqual(t, listP95[round], 300*time.Millisecond)
		assert.LessOrEqual(t, userP95[round], 300*time.Millisecond)
	}
}

package services_test

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/database"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/dto"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/models"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/services"
	"github.com/tldr-it-stepankutaj/openvpn-mng/test/testutil"
)

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

// percentile95 returns the P95 of the given latencies (nearest-rank method).
func percentile95(durations []time.Duration) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(0.95*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func maxDuration(durations []time.Duration) time.Duration {
	var m time.Duration
	for _, d := range durations {
		if d > m {
			m = d
		}
	}
	return m
}

// createUserTB creates a user without requiring *testing.T (benchmarks use
// testing.B). It mirrors testutil.CreateTestUserWithName.
func createUserTB(tb testing.TB, username string, role models.Role) *models.User {
	tb.Helper()
	hashed, err := services.HashPassword("testpassword123")
	require.NoError(tb, err)
	user := &models.User{
		ID:        uuid.New(),
		Username:  username,
		Password:  hashed,
		FirstName: "Load",
		LastName:  "User",
		Email:     username + "@test.com",
		Role:      role,
		IsActive:  true,
		CreatedBy: uuid.New(),
	}
	if err := testutil.TestDB.Create(user).Error; err != nil {
		tb.Fatalf("create user %s: %v", username, err)
	}
	return user
}

// seedLoadDataset builds the A6 fixture: 50 users x 4 sessions = 200 sessions.
// Per user the first three sessions are historical/closed and the last one is
// active, so the dataset obeys the one-active-session-per-user invariant.
func seedLoadDataset(tb testing.TB) (*gorm.DB, []*models.User) {
	tb.Helper()
	db := testutil.SetupTestDBTB(tb)

	const userCount = 50
	const sessionsPerUser = 4

	users := make([]*models.User, 0, userCount)
	for i := 0; i < userCount; i++ {
		users = append(users, createUserTB(tb,
			fmt.Sprintf("loaduser_%02d_%s", i, uuid.NewString()[:6]), models.RoleUser))
	}

	now := time.Now()
	sessions := make([]models.VpnSession, 0, userCount*sessionsPerUser)
	for ui, u := range users {
		for j := 0; j < sessionsPerUser; j++ {
			connected := now.Add(-time.Duration(24*(j+1)+ui) * time.Hour)
			s := models.VpnSession{
				ID:            uuid.New(),
				UserID:        u.ID,
				VpnIP:         fmt.Sprintf("10.8.1.%d", ui+1),
				ClientIP:      fmt.Sprintf("203.0.%d.%d", ui%250, j+1),
				ConnectedAt:   connected,
				CreatedAt:     connected,
				BytesReceived: int64((ui + 1) * (j + 1) * 1000),
				BytesSent:     int64((ui + 1) * (j + 1) * 500),
			}
			if j < sessionsPerUser-1 {
				disconnected := connected.Add(time.Duration(j+1) * time.Hour)
				s.DisconnectedAt = &disconnected
				reason := models.DisconnectReasonUserRequest
				s.DisconnectReason = &reason
			}
			sessions = append(sessions, s)
		}
	}

	for i := range sessions {
		if err := db.Create(&sessions[i]).Error; err != nil {
			tb.Fatalf("seed session %d: %v", i, err)
		}
	}
	return db, users
}

func activeSessionIDs(t *testing.T, svc *services.VpnSessionService, userID uuid.UUID) map[uuid.UUID]struct{} {
	t.Helper()
	active, err := svc.GetActiveSessions()
	require.NoError(t, err)
	ids := make(map[uuid.UUID]struct{})
	for _, s := range active {
		if userID == uuid.Nil || s.UserID == userID {
			ids[s.ID] = struct{}{}
		}
	}
	return ids
}

// ---------------------------------------------------------------------------
// A1: duplicate / late connect reports collapse to the first session
// ---------------------------------------------------------------------------

func TestVpnSession_A1_DuplicateConnectReturnsFirst(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)
	svc := services.NewVpnSessionService()
	user := testutil.CreateTestRegularUser(t)

	connectedAt := time.Now().Add(-time.Minute).UTC().Truncate(time.Second)
	baseReq := func(at time.Time) *dto.CreateVpnSessionRequest {
		return &dto.CreateVpnSessionRequest{
			UserID:      user.ID,
			VpnIP:       "10.8.0.10",
			ClientIP:    "203.0.113.1",
			ConnectedAt: at,
		}
	}

	t.Run("identical replay returns the first session", func(t *testing.T) {
		s1, err := svc.Create(baseReq(connectedAt))
		require.NoError(t, err)
		require.NotNil(t, s1)

		s2, err := svc.Create(baseReq(connectedAt))
		require.NoError(t, err)
		assert.Equal(t, s1.ID, s2.ID, "duplicate connect report must not create a second session")

		var rowCount int64
		require.NoError(t, db.Model(&models.VpnSession{}).Where("user_id = ?", user.ID).Count(&rowCount).Error)
		assert.Equal(t, int64(1), rowCount)

		ids := activeSessionIDs(t, svc, user.ID)
		assert.Len(t, ids, 1)
		_, ok := ids[s1.ID]
		assert.True(t, ok, "the first session must remain the active one")
	})

	t.Run("different timestamp while slot occupied still coalesces to first", func(t *testing.T) {
		// A fresh process/handler would construct a new report with a slightly
		// different connected_at; the active slot rule still returns s1.
		s3, err := svc.Create(baseReq(connectedAt.Add(5 * time.Second)))
		require.NoError(t, err)
		assert.Equal(t, mustFirstSessionID(t, db, user.ID), s3.ID)

		ids := activeSessionIDs(t, svc, user.ID)
		assert.Len(t, ids, 1)
	})
}

func mustFirstSessionID(t *testing.T, db *gorm.DB, userID uuid.UUID) uuid.UUID {
	t.Helper()
	var s models.VpnSession
	require.NoError(t, db.Where("user_id = ? AND disconnected_at IS NULL", userID).
		Order("connected_at ASC, created_at ASC, id ASC").First(&s).Error)
	return s.ID
}

// ---------------------------------------------------------------------------
// A2: repeated disconnect is idempotent; last legal bytes win; no extra rows
// ---------------------------------------------------------------------------

func TestVpnSession_A2_DuplicateDisconnectLastValidWins(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)
	svc := services.NewVpnSessionService()
	user := testutil.CreateTestRegularUser(t)

	connectedAt := time.Now().Add(-2 * time.Hour).UTC()
	session, err := svc.Create(&dto.CreateVpnSessionRequest{
		UserID: user.ID, VpnIP: "10.8.0.11", ClientIP: "203.0.113.2", ConnectedAt: connectedAt,
	})
	require.NoError(t, err)

	reason1 := models.DisconnectReasonUserRequest
	first := &dto.UpdateVpnSessionRequest{
		DisconnectedAt:   connectedAt.Add(2 * time.Hour),
		BytesReceived:    1000,
		BytesSent:        500,
		DisconnectReason: &reason1,
	}
	got1, err := svc.Disconnect(session.ID, first)
	require.NoError(t, err)
	require.NotNil(t, got1.DisconnectedAt)
	assert.Equal(t, int64(1000), got1.BytesReceived)
	assert.Equal(t, int64(500), got1.BytesSent)

	// Second report: different (larger) cumulative counters, later timestamp,
	// different reason. It must reconcile the same row.
	reason2 := models.DisconnectReasonTimeout
	second := &dto.UpdateVpnSessionRequest{
		DisconnectedAt:   connectedAt.Add(3 * time.Hour),
		BytesReceived:    2000,
		BytesSent:        900,
		DisconnectReason: &reason2,
	}
	got2, err := svc.Disconnect(session.ID, second)
	require.NoError(t, err)
	assert.Equal(t, session.ID, got2.ID)
	assert.Equal(t, int64(2000), got2.BytesReceived, "final bytes take the last legal report")
	assert.Equal(t, int64(900), got2.BytesSent)
	require.NotNil(t, got2.DisconnectReason)
	assert.Equal(t, models.DisconnectReasonTimeout, *got2.DisconnectReason)
	assert.True(t, got2.DisconnectedAt.Equal(connectedAt.Add(3*time.Hour)))

	var rowCount int64
	require.NoError(t, db.Model(&models.VpnSession{}).Where("id = ?", session.ID).Count(&rowCount).Error)
	assert.Equal(t, int64(1), rowCount, "repeated disconnect must not create extra records")

	// The session has left the active list.
	ids := activeSessionIDs(t, svc, user.ID)
	assert.Empty(t, ids)

	// A stale duplicate carrying a pre-connect timestamp is rejected and must
	// not regress the terminal state.
	stale := &dto.UpdateVpnSessionRequest{
		DisconnectedAt:   connectedAt.Add(-time.Minute),
		BytesReceived:    1,
		BytesSent:        1,
		DisconnectReason: &reason1,
	}
	_, err = svc.Disconnect(session.ID, stale)
	require.Error(t, err)
	assert.True(t, errors.Is(err, services.ErrInvalidDisconnectTime))

	after, err := svc.GetByID(session.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(2000), after.BytesReceived, "rejected stale report must not overwrite final bytes")
	assert.Equal(t, int64(900), after.BytesSent)
	require.NotNil(t, after.DisconnectedAt)
	assert.True(t, after.DisconnectedAt.Equal(connectedAt.Add(3*time.Hour)),
		"terminal disconnect time must never move backwards")

	// User usage stats reflect the final counters exactly once.
	users, total, err := svc.GetUserUsageStats(1, 100)
	require.NoError(t, err)
	assert.Equal(t, int64(1), total)
	require.Len(t, users, 1)
	assert.Equal(t, user.ID, users[0].UserID)
	assert.Equal(t, int64(1), users[0].TotalSessions)
	assert.Equal(t, int64(2000), users[0].TotalBytesReceived)
	assert.Equal(t, int64(900), users[0].TotalBytesSent)
}

// ---------------------------------------------------------------------------
// A3: disconnect time before connect time is rejected, session stays active
// ---------------------------------------------------------------------------

func TestVpnSession_A3_RejectsDisconnectBeforeConnect(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)
	svc := services.NewVpnSessionService()
	user := testutil.CreateTestRegularUser(t)

	connectedAt := time.Now().Add(-2 * time.Hour).UTC()
	session, err := svc.Create(&dto.CreateVpnSessionRequest{
		UserID: user.ID, VpnIP: "10.8.0.12", ClientIP: "203.0.113.3", ConnectedAt: connectedAt,
	})
	require.NoError(t, err)

	bad := &dto.UpdateVpnSessionRequest{
		DisconnectedAt: connectedAt.Add(-1 * time.Hour), // before connect
		BytesReceived:  999,
		BytesSent:      999,
	}
	_, err = svc.Disconnect(session.ID, bad)
	require.Error(t, err)
	assert.True(t, errors.Is(err, services.ErrInvalidDisconnectTime),
		"expected ErrInvalidDisconnectTime, got %v", err)

	got, err := svc.GetByID(session.ID)
	require.NoError(t, err)
	assert.Nil(t, got.DisconnectedAt, "session must remain active after rejected report")
	assert.Equal(t, int64(0), got.BytesReceived, "bytes must be unchanged")
	assert.Equal(t, int64(0), got.BytesSent)

	ids := activeSessionIDs(t, svc, user.ID)
	_, ok := ids[session.ID]
	assert.True(t, ok, "rejected disconnect must keep the session in the active list")
}

// ---------------------------------------------------------------------------
// A4: concurrent connect/disconnect interleaving converges to consistent state
// ---------------------------------------------------------------------------

func TestVpnSession_A4_ConcurrentInterleavingConverges(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)
	svc := services.NewVpnSessionService()
	user := testutil.CreateTestRegularUser(t)

	const workers = 24
	const iterations = 25

	var wg sync.WaitGroup
	var unexpected int64
	var createsOK int64
	var disconnectsOK int64
	start := make(chan struct{})

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				// Each report is legal: its connected_at is in the past and
				// every disconnect timestamp is "now".
				connectedAt := time.Now().Add(-time.Duration(i+1) * time.Second)
				req := &dto.CreateVpnSessionRequest{
					UserID:      user.ID,
					VpnIP:       "10.8.0.77",
					ClientIP:    "203.0.113.7",
					ConnectedAt: connectedAt,
				}
				session, err := svc.Create(req)
				if err != nil {
					atomic.AddInt64(&unexpected, 1)
					continue
				}
				atomic.AddInt64(&createsOK, 1)

				dreq := &dto.UpdateVpnSessionRequest{
					DisconnectedAt: time.Now(),
					BytesReceived:  int64(1000 + worker*iterations + i),
					BytesSent:      int64(500 + worker*iterations + i),
				}
				if _, err := svc.Disconnect(session.ID, dreq); err != nil {
					atomic.AddInt64(&unexpected, 1)
				} else {
					atomic.AddInt64(&disconnectsOK, 1)
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()

	assert.Equal(t, int64(0), atomic.LoadInt64(&unexpected),
		"no lifecycle call may fail under interleaving (creates=%d disconnects=%d)",
		atomic.LoadInt64(&createsOK), atomic.LoadInt64(&disconnectsOK))
	assert.Equal(t, int64(workers*iterations), atomic.LoadInt64(&createsOK))
	assert.Equal(t, int64(workers*iterations), atomic.LoadInt64(&disconnectsOK))

	// Invariant 1: at most one active row for the user in persistent state.
	var activeRows int64
	require.NoError(t, db.Model(&models.VpnSession{}).
		Where("user_id = ? AND disconnected_at IS NULL", user.ID).Count(&activeRows).Error)
	assert.LessOrEqual(t, activeRows, int64(1), "duplicate active rows survived concurrency")

	// Invariant 2: the active list and the persisted predicate agree exactly.
	active, err := svc.GetActiveSessions()
	require.NoError(t, err)
	var activeListForUser int
	for _, s := range active {
		if s.UserID == user.ID {
			activeListForUser++
			assert.Nil(t, s.DisconnectedAt)
		}
	}
	assert.Equal(t, int(activeRows), activeListForUser,
		"active list and persisted active rows disagree")

	// Invariant 3: no terminal row has disconnect before connect.
	var inverted int64
	require.NoError(t, db.Model(&models.VpnSession{}).
		Where("disconnected_at IS NOT NULL AND disconnected_at < connected_at").
		Count(&inverted).Error)
	assert.Equal(t, int64(0), inverted)

	// Invariant 4: every session row is self-consistent and the user usage
	// aggregation equals the direct SUM over the session table.
	var sumRecv, sumSent int64
	row := db.Model(&models.VpnSession{}).
		Select("COALESCE(SUM(bytes_received),0), COALESCE(SUM(bytes_sent),0)").
		Where("user_id = ?", user.ID).Row()
	require.NoError(t, row.Scan(&sumRecv, &sumSent))

	users, total, err := svc.GetUserUsageStats(1, 100)
	require.NoError(t, err)
	assert.Equal(t, int64(1), total)
	require.Len(t, users, 1)
	assert.Equal(t, sumRecv, users[0].TotalBytesReceived)
	assert.Equal(t, sumSent, users[0].TotalBytesSent)

	// The race detector must be clean when this test is run with -race; the
	// package-level lock registry and DB handles are shared safely.
}

// TestVpnSession_A4_ConcurrentDuplicateConnects hammers identical connect
// reports from many goroutines; exactly one active session must result.
func TestVpnSession_A4_ConcurrentDuplicateConnects(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)
	svc := services.NewVpnSessionService()
	user := testutil.CreateTestRegularUser(t)
	connectedAt := time.Now().Add(-time.Minute).UTC()

	const goroutines = 32
	var wg sync.WaitGroup
	ids := make(chan uuid.UUID, goroutines*4)
	start := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 4; i++ {
				s, err := svc.Create(&dto.CreateVpnSessionRequest{
					UserID: user.ID, VpnIP: "10.8.0.88", ClientIP: "203.0.113.8", ConnectedAt: connectedAt,
				})
				if err != nil {
					t.Errorf("concurrent create failed: %v", err)
					return
				}
				ids <- s.ID
			}
		}()
	}
	close(start)
	wg.Wait()
	close(ids)

	first := uuid.Nil
	seen := make(map[uuid.UUID]int)
	for id := range ids {
		seen[id]++
		if first == uuid.Nil {
			first = id
		}
		assert.Equal(t, first, id, "all concurrent duplicate creates must resolve to the same session")
	}
	assert.Len(t, seen, 1)

	var activeRows int64
	require.NoError(t, db.Model(&models.VpnSession{}).
		Where("user_id = ? AND disconnected_at IS NULL", user.ID).Count(&activeRows).Error)
	assert.Equal(t, int64(1), activeRows)
}

// ---------------------------------------------------------------------------
// A5: restart recovery from persisted file-backed data
// ---------------------------------------------------------------------------

func openFileDB(t *testing.T, path string) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(path+"?_busy_timeout=10000&_journal_mode=WAL"), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(
		&models.User{}, &models.Group{}, &models.Network{},
		&models.UserGroup{}, &models.NetworkGroup{},
		&models.VpnSession{}, &models.VpnTrafficStats{}, &models.AuditLog{},
	))
	return db
}

func closeDB(t *testing.T, db *gorm.DB) {
	t.Helper()
	sqlDB, err := db.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Close())
}

func TestVpnSession_A5_RestartRecoveryFromPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "restart.db")

	// ---- First "process": write a mixed active/closed dataset ----
	db1 := testutil.SetupFileTestDB(t, path)
	svc1 := services.NewVpnSessionService()
	userActive := testutil.CreateTestRegularUser(t)
	userClosed := testutil.CreateTestRegularUser(t)

	activeSession, err := svc1.Create(&dto.CreateVpnSessionRequest{
		UserID: userActive.ID, VpnIP: "10.8.0.21", ClientIP: "203.0.113.21",
		ConnectedAt: time.Now().Add(-30 * time.Minute),
	})
	require.NoError(t, err)

	closedSession, err := svc1.Create(&dto.CreateVpnSessionRequest{
		UserID: userClosed.ID, VpnIP: "10.8.0.22", ClientIP: "203.0.113.22",
		ConnectedAt: time.Now().Add(-2 * time.Hour),
	})
	require.NoError(t, err)
	reason := models.DisconnectReasonUserRequest
	_, err = svc1.Disconnect(closedSession.ID, &dto.UpdateVpnSessionRequest{
		DisconnectedAt:   time.Now().Add(-time.Hour),
		BytesReceived:    100,
		BytesSent:        50,
		DisconnectReason: &reason,
	})
	require.NoError(t, err)

	activeBefore := activeSessionIDs(t, svc1, uuid.Nil)
	require.Len(t, activeBefore, 1)
	_, err = database.EnsureSessionIntegrity(db1)
	require.NoError(t, err)
	closeDB(t, db1)

	// ---- "Restart": fresh handle to the same file, migration + recovery ----
	db2 := openFileDB(t, path)
	report, err := database.EnsureSessionIntegrity(db2)
	require.NoError(t, err)
	assert.True(t, report.ActiveUniqueIndexEnsured)
	assert.Equal(t, 0, report.DuplicateActiveGroups)
	assert.Equal(t, int64(0), report.InvertedTimesRepaired)
	database.SetDB(db2)
	testutil.TestDB = db2

	svc2 := services.NewVpnSessionService()
	activeAfter := activeSessionIDs(t, svc2, uuid.Nil)
	assert.Equal(t, activeBefore, activeAfter, "active set must survive restart unchanged")
	_, stillActive := activeAfter[activeSession.ID]
	assert.True(t, stillActive)

	reloadedClosed, err := svc2.GetByID(closedSession.ID)
	require.NoError(t, err)
	require.NotNil(t, reloadedClosed.DisconnectedAt)
	assert.Equal(t, int64(100), reloadedClosed.BytesReceived)
	assert.Equal(t, int64(50), reloadedClosed.BytesSent)

	reloadedActive, err := svc2.GetByID(activeSession.ID)
	require.NoError(t, err)
	assert.Nil(t, reloadedActive.DisconnectedAt)

	closeDB(t, db2)
}

// TestVpnSession_A5_RecoveryRepairsLegacyDirtyState seeds the exact corruption
// the legacy implementation produced (duplicate active rows per user and an
// inverted disconnect time), runs recovery, and verifies convergence plus the
// new hard uniqueness constraint.
func TestVpnSession_A5_RecoveryRepairsLegacyDirtyState(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)
	user := testutil.CreateTestRegularUser(t)

	base := time.Now().Add(-3 * time.Hour)
	// Two legacy duplicate active rows for the same user.
	first := models.VpnSession{ID: uuid.New(), UserID: user.ID, VpnIP: "10.8.0.31", ConnectedAt: base, CreatedAt: base}
	second := models.VpnSession{ID: uuid.New(), UserID: user.ID, VpnIP: "10.8.0.31", ConnectedAt: base.Add(time.Minute), CreatedAt: base.Add(time.Minute)}
	require.NoError(t, db.Create(&first).Error)
	require.NoError(t, db.Create(&second).Error)

	// A terminal row whose disconnect was rewritten before its connect.
	invertedConn := time.Now().Add(-5 * time.Hour)
	invertedDisc := invertedConn.Add(-2 * time.Hour)
	bad := models.VpnSession{
		ID: uuid.New(), UserID: user.ID, VpnIP: "10.8.0.32",
		ConnectedAt: invertedConn, DisconnectedAt: &invertedDisc,
		BytesReceived: 42, BytesSent: 7,
	}
	require.NoError(t, db.Create(&bad).Error)

	report, err := database.EnsureSessionIntegrity(db)
	require.NoError(t, err)
	assert.Equal(t, 1, report.DuplicateActiveGroups)
	assert.Equal(t, 1, report.DuplicateActiveRowsClosed)
	assert.Equal(t, int64(1), report.InvertedTimesRepaired)
	assert.True(t, report.ActiveUniqueIndexEnsured)

	// Exactly one active row remains: the earliest session.
	var active []models.VpnSession
	require.NoError(t, db.Where("user_id = ? AND disconnected_at IS NULL", user.ID).Find(&active).Error)
	require.Len(t, active, 1)
	assert.Equal(t, first.ID, active[0].ID)

	// The surplus row is terminal with a legal timestamp and RECONCILED reason.
	var closedSecond models.VpnSession
	require.NoError(t, db.First(&closedSecond, "id = ?", second.ID).Error)
	require.NotNil(t, closedSecond.DisconnectedAt)
	assert.True(t, !closedSecond.DisconnectedAt.Before(closedSecond.ConnectedAt))
	require.NotNil(t, closedSecond.DisconnectReason)
	assert.Equal(t, models.DisconnectReasonReconciled, *closedSecond.DisconnectReason)

	// The inverted row was clamped to its connect time.
	var fixedBad models.VpnSession
	require.NoError(t, db.First(&fixedBad, "id = ?", bad.ID).Error)
	require.NotNil(t, fixedBad.DisconnectedAt)
	assert.True(t, fixedBad.DisconnectedAt.Equal(fixedBad.ConnectedAt))

	// The partial unique index now rejects any further duplicate active row.
	duplicate := models.VpnSession{ID: uuid.New(), UserID: user.ID, VpnIP: "10.8.0.33", ConnectedAt: time.Now()}
	err = db.Create(&duplicate).Error
	require.Error(t, err, "database unique constraint must block a second active row")

	// Recovery is idempotent.
	report2, err := database.EnsureSessionIntegrity(db)
	require.NoError(t, err)
	assert.Equal(t, 0, report2.DuplicateActiveGroups)
	assert.Equal(t, int64(0), report2.InvertedTimesRepaired)
}

// ---------------------------------------------------------------------------
// A7: repeated identical traffic reports count once in user usage stats
// ---------------------------------------------------------------------------

func TestVpnSession_A7_RepeatedTrafficNotDoubleCounted(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)
	svc := services.NewVpnSessionService()
	user := testutil.CreateTestRegularUser(t)

	session, err := svc.Create(&dto.CreateVpnSessionRequest{
		UserID: user.ID, VpnIP: "10.8.0.41", ClientIP: "203.0.113.41",
		ConnectedAt: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)

	report := &dto.UpdateVpnSessionRequest{
		DisconnectedAt: time.Now(),
		BytesReceived:  12345,
		BytesSent:      6789,
	}
	for i := 0; i < 4; i++ {
		_, err := svc.Disconnect(session.ID, report)
		require.NoError(t, err)
	}

	users, total, err := svc.GetUserUsageStats(1, 100)
	require.NoError(t, err)
	assert.Equal(t, int64(1), total)
	require.Len(t, users, 1)
	assert.Equal(t, user.ID, users[0].UserID)
	assert.Equal(t, int64(1), users[0].TotalSessions, "one session counted once")
	assert.Equal(t, int64(12345), users[0].TotalBytesReceived)
	assert.Equal(t, int64(6789), users[0].TotalBytesSent)

	stats, err := svc.GetUsageStats()
	require.NoError(t, err)
	assert.Equal(t, int64(1), stats.TotalSessions)
	assert.Equal(t, int64(0), stats.ActiveSessions)
	assert.Equal(t, int64(12345), stats.TotalBytesReceived)
	assert.Equal(t, int64(6789), stats.TotalBytesSent)

	// The periodic delta channel is replay-idempotent as well.
	statsSvc := services.NewVpnTrafficStatsService()
	ts := time.Now().UTC().Truncate(time.Second)
	delta := &dto.CreateVpnTrafficStatsRequest{
		SessionID: session.ID, Timestamp: ts,
		BytesReceivedDelta: 100, BytesSentDelta: 40,
	}
	s1, err := statsSvc.Create(delta)
	require.NoError(t, err)
	s2, err := statsSvc.Create(delta)
	require.NoError(t, err)
	assert.Equal(t, s1.ID, s2.ID)
	var deltaRows int64
	require.NoError(t, db.Model(&models.VpnTrafficStats{}).Where("session_id = ?", session.ID).Count(&deltaRows).Error)
	assert.Equal(t, int64(1), deltaRows)

	// A distinct interval is a separate archive row.
	delta2 := *delta
	delta2.Timestamp = ts.Add(5 * time.Minute)
	_, err = statsSvc.Create(&delta2)
	require.NoError(t, err)
	require.NoError(t, db.Model(&models.VpnTrafficStats{}).Where("session_id = ?", session.ID).Count(&deltaRows).Error)
	assert.Equal(t, int64(2), deltaRows)

	recv, sent, count, err := svc.ReconcileTrafficStats(session.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(200), recv)
	assert.Equal(t, int64(80), sent)
	assert.Equal(t, int64(2), count)
}

// ---------------------------------------------------------------------------
// A8: write failure leaves no half-update; retry reaches the same terminal state
// ---------------------------------------------------------------------------

func TestVpnSession_A8_DisconnectFailureAtomicAndRetry(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)
	svc := services.NewVpnSessionService()
	user := testutil.CreateTestRegularUser(t)

	session, err := svc.Create(&dto.CreateVpnSessionRequest{
		UserID: user.ID, VpnIP: "10.8.0.51", ClientIP: "203.0.113.51",
		ConnectedAt: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)

	// Inject a persistence-layer failure on every session UPDATE.
	require.NoError(t, db.Exec(`
		CREATE TRIGGER fail_session_update
		BEFORE UPDATE ON vpn_sessions
		BEGIN
			SELECT RAISE(ABORT, 'injected disconnect write failure');
		END
	`).Error)

	_, err = svc.Disconnect(session.ID, &dto.UpdateVpnSessionRequest{
		DisconnectedAt: time.Now(), BytesReceived: 111, BytesSent: 222,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "injected disconnect write failure")

	// No half-update: the session is still active with untouched counters.
	got, err := svc.GetByID(session.ID)
	require.NoError(t, err)
	assert.Nil(t, got.DisconnectedAt)
	assert.Equal(t, int64(0), got.BytesReceived)
	assert.Equal(t, int64(0), got.BytesSent)

	// Remove the fault and retry: the first legal report finalizes cleanly.
	require.NoError(t, db.Exec(`DROP TRIGGER fail_session_update`).Error)
	reason := models.DisconnectReasonServerShutdown
	final, err := svc.Disconnect(session.ID, &dto.UpdateVpnSessionRequest{
		DisconnectedAt: time.Now(), BytesReceived: 333, BytesSent: 444, DisconnectReason: &reason,
	})
	require.NoError(t, err)
	require.NotNil(t, final.DisconnectedAt)
	assert.Equal(t, int64(333), final.BytesReceived)
	assert.Equal(t, int64(444), final.BytesSent)

	// Retrying the same report yields the same consistent terminal state.
	again, err := svc.Disconnect(session.ID, &dto.UpdateVpnSessionRequest{
		DisconnectedAt: *final.DisconnectedAt, BytesReceived: 333, BytesSent: 444, DisconnectReason: &reason,
	})
	require.NoError(t, err)
	assert.Equal(t, final.ID, again.ID)
	assert.Equal(t, int64(333), again.BytesReceived)
	assert.Equal(t, int64(444), again.BytesSent)
	assert.NotNil(t, again.DisconnectedAt)
}

// ---------------------------------------------------------------------------
// A6: 200 sessions / 50 users — P95 <= 300ms for list and user stats,
// measured over three repeated rounds with stable results.
// ---------------------------------------------------------------------------

func TestVpnSession_A6_PerformanceBudgetThreeRounds(t *testing.T) {
	db, _ := seedLoadDataset(t)
	defer testutil.CleanupTestDB(t, db)
	svc := services.NewVpnSessionService()

	// Warm up caches / prepared statements before measuring.
	for i := 0; i < 20; i++ {
		_, _, err := svc.List(&dto.VpnSessionFilter{Page: 1, PageSize: 100})
		require.NoError(t, err)
		_, _, err = svc.GetUserUsageStats(1, 100)
		require.NoError(t, err)
	}

	const callsPerRound = 200
	var listP95, userP95 [3]time.Duration

	for round := 0; round < 3; round++ {
		listLatencies := make([]time.Duration, 0, callsPerRound)
		userLatencies := make([]time.Duration, 0, callsPerRound)

		for i := 0; i < callsPerRound; i++ {
			start := time.Now()
			sessions, total, err := svc.List(&dto.VpnSessionFilter{Page: 1, PageSize: 100})
			listLatencies = append(listLatencies, time.Since(start))
			require.NoError(t, err)
			assert.Equal(t, int64(200), total)
			assert.Len(t, sessions, 100)

			start = time.Now()
			users, userTotal, err := svc.GetUserUsageStats(1, 100)
			userLatencies = append(userLatencies, time.Since(start))
			require.NoError(t, err)
			assert.Equal(t, int64(50), userTotal)
			assert.Len(t, users, 50)
		}

		listP95[round] = percentile95(listLatencies)
		userP95[round] = percentile95(userLatencies)
		t.Logf("round %d/3  session-list P95=%8v max=%8v | user-stats P95=%8v max=%8v",
			round+1, listP95[round], maxDuration(listLatencies),
			userP95[round], maxDuration(userLatencies))

		assert.LessOrEqual(t, listP95[round], 300*time.Millisecond,
			"session list P95 %v exceeds 300ms budget in round %d", listP95[round], round+1)
		assert.LessOrEqual(t, userP95[round], 300*time.Millisecond,
			"user usage stats P95 %v exceeds 300ms budget in round %d", userP95[round], round+1)
	}

	// Stability across the three repeated rounds: no order-of-magnitude drift.
	for name, p95 := range map[string][3]time.Duration{"session-list": listP95, "user-stats": userP95} {
		minP := p95[0]
		maxP := p95[0]
		median := p95[1]
		all := append([]time.Duration(nil), p95[:]...)
		sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
		median = all[1]
		for _, d := range p95 {
			if d < minP {
				minP = d
			}
			if d > maxP {
				maxP = d
			}
		}
		stable := maxP <= 5*median || maxP <= 50*time.Millisecond
		assert.True(t, stable,
			"%s P95 rounds unstable: min=%v median=%v max=%v", name, minP, median, maxP)
		t.Logf("stability %s: min=%v median=%v max=%v", name, minP, median, maxP)
	}
}

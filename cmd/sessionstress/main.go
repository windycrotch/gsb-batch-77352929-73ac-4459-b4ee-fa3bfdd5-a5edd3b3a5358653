// Command sessionstress is a reproducible load/budget harness for the VPN
// session read paths. It seeds the A6 fixture (default: 200 sessions across
// 50 users), then runs three repeated measurement rounds against the same
// service code used by the HTTP handlers and reports P95 latency for the
// admin session list and the per-user usage aggregation.
//
// Exit code 0 means every round satisfied the 300ms P95 budget and the
// dataset invariants held; non-zero means a budget or invariant failure.
//
// Example:
//
//	go run ./cmd/sessionstress -users=50 -sessions=200 -rounds=3 -calls=200
package main

import (
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/database"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/dto"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/models"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/services"
)

const budget = 300 * time.Millisecond

type roundResult struct {
	round        int
	listP95      time.Duration
	listMax      time.Duration
	userStatsP95 time.Duration
	userStatsMax time.Duration
}

func p95(ds []time.Duration) time.Duration {
	sorted := append([]time.Duration(nil), ds...)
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

func maxDur(ds []time.Duration) time.Duration {
	var m time.Duration
	for _, d := range ds {
		if d > m {
			m = d
		}
	}
	return m
}

func main() {
	userN := flag.Int("users", 50, "number of users to seed")
	sessionN := flag.Int("sessions", 200, "total number of sessions to seed")
	roundN := flag.Int("rounds", 3, "measurement rounds (stability check)")
	callN := flag.Int("calls", 200, "measured calls per endpoint per round")
	dbPath := flag.String("db", "", "sqlite file path (default: temp file removed after run)")
	keepDB := flag.Bool("keep-db", false, "keep the sqlite file (and WAL) after the run")
	flag.Parse()

	if *userN <= 0 || *sessionN <= 0 || *roundN <= 0 || *callN <= 0 {
		fmt.Fprintln(os.Stderr, "users, sessions, rounds and calls must be positive")
		os.Exit(2)
	}
	if *sessionN < *userN {
		fmt.Fprintln(os.Stderr, "sessions must be >= users so every user has at least one session")
		os.Exit(2)
	}

	path := *dbPath
	createdTemp := false
	if path == "" {
		f, err := os.CreateTemp("", "sessionstress-*.db")
		if err != nil {
			fmt.Fprintf(os.Stderr, "create temp db: %v\n", err)
			os.Exit(2)
		}
		path = f.Name()
		_ = f.Close()
		createdTemp = true
	}
	if !*keepDB && createdTemp {
		defer os.Remove(path)
		defer os.Remove(path + "-wal")
		defer os.Remove(path + "-shm")
	}

	db, err := gorm.Open(database.OpenSQLiteDialector(path+"?_busy_timeout=10000&_journal_mode=WAL"), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "open sqlite %s: %v\n", path, err)
		os.Exit(2)
	}
	sqlDB, _ := db.DB()
	defer sqlDB.Close()

	if err := db.AutoMigrate(
		&models.User{}, &models.Group{}, &models.Network{},
		&models.UserGroup{}, &models.NetworkGroup{},
		&models.VpnSession{}, &models.VpnTrafficStats{}, &models.AuditLog{},
	); err != nil {
		fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
		os.Exit(2)
	}
	report, err := database.EnsureSessionIntegrity(db)
	if err != nil {
		fmt.Fprintf(os.Stderr, "session integrity: %v\n", err)
		os.Exit(2)
	}
	database.SetDB(db)

	if err := seed(db, *userN, *sessionN); err != nil {
		fmt.Fprintf(os.Stderr, "seed: %v\n", err)
		os.Exit(2)
	}

	svc := services.NewVpnSessionService()

	// Verify dataset invariants before measuring.
	var violatingActiveUsers int64
	if err := db.Raw(`
		SELECT COUNT(*) FROM (
			SELECT user_id FROM vpn_sessions
			 WHERE disconnected_at IS NULL
			 GROUP BY user_id HAVING COUNT(*) > 1
		)`).Scan(&violatingActiveUsers).Error; err != nil {
		fmt.Fprintf(os.Stderr, "invariant check: %v\n", err)
		os.Exit(2)
	}
	if violatingActiveUsers != 0 {
		fmt.Fprintf(os.Stderr, "seed invariant violated: %d users with multiple active sessions\n", violatingActiveUsers)
		os.Exit(1)
	}
	var inverted int64
	db.Model(&models.VpnSession{}).
		Where("disconnected_at IS NOT NULL AND disconnected_at < connected_at").
		Count(&inverted)
	if inverted != 0 {
		fmt.Fprintf(os.Stderr, "seed invariant violated: %d inverted disconnect times\n", inverted)
		os.Exit(1)
	}

	// Warmup.
	for i := 0; i < 20; i++ {
		if _, _, err := svc.List(&dto.VpnSessionFilter{Page: 1, PageSize: 100}); err != nil {
			fmt.Fprintf(os.Stderr, "warmup list: %v\n", err)
			os.Exit(2)
		}
		if _, _, err := svc.GetUserUsageStats(1, 100); err != nil {
			fmt.Fprintf(os.Stderr, "warmup user stats: %v\n", err)
			os.Exit(2)
		}
	}

	fmt.Printf("session stress: users=%d sessions=%d rounds=%d calls/endpoint/round=%d budget=%s db=%s\n",
		*userN, *sessionN, *roundN, *callN, budget, path)
	fmt.Printf("integrity index ensured=%v (repaired inverted=%d duplicate groups=%d closed rows=%d)\n",
		report.ActiveUniqueIndexEnsured, report.InvertedTimesRepaired,
		report.DuplicateActiveGroups, report.DuplicateActiveRowsClosed)

	results := make([]roundResult, 0, *roundN)
	failed := false
	for r := 1; r <= *roundN; r++ {
		listLat := make([]time.Duration, 0, *callN)
		userLat := make([]time.Duration, 0, *callN)
		for i := 0; i < *callN; i++ {
			t0 := time.Now()
			listSessions, total, err := svc.List(&dto.VpnSessionFilter{Page: 1, PageSize: 100})
			listLat = append(listLat, time.Since(t0))
			if err != nil {
				fmt.Fprintf(os.Stderr, "list call: %v\n", err)
				os.Exit(2)
			}
			if total != int64(*sessionN) || len(listSessions) != min(100, *sessionN) {
				fmt.Fprintf(os.Stderr, "unexpected list result total=%d len=%d\n", total, len(listSessions))
				os.Exit(1)
			}

			t0 = time.Now()
			userStats, userTotal, err := svc.GetUserUsageStats(1, 100)
			userLat = append(userLat, time.Since(t0))
			if err != nil {
				fmt.Fprintf(os.Stderr, "user stats call: %v\n", err)
				os.Exit(2)
			}
			if userTotal != int64(*userN) || len(userStats) != min(100, *userN) {
				fmt.Fprintf(os.Stderr, "unexpected user stats total=%d len=%d\n", userTotal, len(userStats))
				os.Exit(1)
			}
		}
		rr := roundResult{
			round:        r,
			listP95:      p95(listLat),
			listMax:      maxDur(listLat),
			userStatsP95: p95(userLat),
			userStatsMax: maxDur(userLat),
		}
		results = append(results, rr)
		fmt.Printf("round %d/%d  session-list P95=%8v max=%8v | user-stats P95=%8v max=%8v\n",
			r, *roundN, rr.listP95, rr.listMax, rr.userStatsP95, rr.userStatsMax)
		if rr.listP95 > budget || rr.userStatsP95 > budget {
			failed = true
			fmt.Fprintf(os.Stderr, "round %d breached the %s P95 budget\n", r, budget)
		}
	}

	// Stability summary across rounds.
	var listP95s, userP95s []time.Duration
	for _, rr := range results {
		listP95s = append(listP95s, rr.listP95)
		userP95s = append(userP95s, rr.userStatsP95)
	}
	lMin, lMed, lMax := spread(listP95s)
	uMin, uMed, uMax := spread(userP95s)
	fmt.Printf("stability session-list: min=%v median=%v max=%v\n", lMin, lMed, lMax)
	fmt.Printf("stability user-stats:  min=%v median=%v max=%v\n", uMin, uMed, uMax)

	if failed {
		fmt.Println("RESULT: FAIL (P95 budget exceeded)")
		os.Exit(1)
	}
	fmt.Println("RESULT: PASS (all rounds within P95 budget; state invariants holds)")
}

func spread(ds []time.Duration) (min, median, max time.Duration) {
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	min = sorted[0]
	max = sorted[len(sorted)-1]
	median = sorted[len(sorted)/2]
	return
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// seed creates users and distributes exactly sessionCount sessions across
// them (each user gets at least one). The last session of each user is left
// active and all earlier sessions are closed, so the fixture obeys the
// one-active-session-per-user invariant and contains exactly userCount active
// rows.
func seed(db *gorm.DB, userCount, sessionCount int) error {
	hashed, err := services.HashPassword("stress-password-123")
	if err != nil {
		return err
	}
	users := make([]models.User, userCount)
	for i := 0; i < userCount; i++ {
		id := uuid.New()
		users[i] = models.User{
			ID:        id,
			Username:  fmt.Sprintf("stress_user_%03d_%s", i, uuid.NewString()[:6]),
			Password:  hashed,
			FirstName: "Stress",
			LastName:  "User",
			Email:     fmt.Sprintf("stress_%03d_%s@example.com", i, uuid.NewString()[:6]),
			Role:      models.RoleUser,
			IsActive:  true,
			CreatedBy: id,
		}
		if err := db.Create(&users[i]).Error; err != nil {
			return fmt.Errorf("create user %d: %w", i, err)
		}
	}

	// Distribute sessions as evenly as possible: base per user plus a remainder
	// of one for the first `remainder` users.
	base := sessionCount / userCount
	remainder := sessionCount % userCount

	now := time.Now()
	reason := models.DisconnectReasonUserRequest
	sessionIndex := 0
	for ui, u := range users {
		count := base
		if ui < remainder {
			count++
		}
		for j := 0; j < count; j++ {
			connected := now.Add(-time.Duration(24*(j+1)+ui) * time.Hour)
			s := models.VpnSession{
				ID:            uuid.New(),
				UserID:        u.ID,
				VpnIP:         fmt.Sprintf("10.99.%d.%d", ui/250+1, ui%250+1),
				ClientIP:      fmt.Sprintf("198.51.100.%d", (sessionIndex%250)+1),
				ConnectedAt:   connected,
				CreatedAt:     connected,
				BytesReceived: int64((sessionIndex + 1) * 1024),
				BytesSent:     int64((sessionIndex + 1) * 512),
			}
			if j < count-1 {
				disc := connected.Add(time.Duration(j+1) * time.Hour)
				s.DisconnectedAt = &disc
				s.DisconnectReason = &reason
			}
			if err := db.Create(&s).Error; err != nil {
				return fmt.Errorf("create session %d: %w", sessionIndex, err)
			}
			sessionIndex++
		}
	}
	return nil
}

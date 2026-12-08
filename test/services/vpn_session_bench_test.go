package services_test

import (
	"testing"

	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/dto"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/services"
)

// BenchmarkVpnSession_List200 seeds the A6 fixture (200 sessions / 50 users)
// once and times the admin session list read path (count + preloaded user
// page). Run with:
//
//	go test ./test/services/... -run VpnSession -bench BenchmarkVpnSession -benchtime=3x
func BenchmarkVpnSession_List200(b *testing.B) {
	db, _ := seedLoadDataset(b)
	defer func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}()
	svc := services.NewVpnSessionService()
	filter := &dto.VpnSessionFilter{Page: 1, PageSize: 100}

	// Warm caches.
	for i := 0; i < 10; i++ {
		if _, _, err := svc.List(filter); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := svc.List(filter); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkVpnSession_UserUsageStats50 times the per-user aggregation used by
// the user usage dashboard.
func BenchmarkVpnSession_UserUsageStats50(b *testing.B) {
	db, _ := seedLoadDataset(b)
	defer func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}()
	svc := services.NewVpnSessionService()

	for i := 0; i < 10; i++ {
		if _, _, err := svc.GetUserUsageStats(1, 100); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := svc.GetUserUsageStats(1, 100); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkVpnSession_ActiveList times the active-sessions endpoint read.
func BenchmarkVpnSession_ActiveList(b *testing.B) {
	db, _ := seedLoadDataset(b)
	defer func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}()
	svc := services.NewVpnSessionService()

	for i := 0; i < 10; i++ {
		if _, err := svc.GetActiveSessions(); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := svc.GetActiveSessions(); err != nil {
			b.Fatal(err)
		}
	}
}

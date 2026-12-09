//go:build cgo

package api

import (
	"path/filepath"
	"testing"
	"time"

	"forgeturl-server/dal"
	"forgeturl-server/dal/model"
	"forgeturl-server/dal/query"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// newSQLiteSpace wires the real DAL/transaction path against a file-backed
// SQLite database in the test's temp directory. It exercises real SQL
// transactions, the ON CONFLICT upsert, physical rebuilds and the same
// query/locking code paths as production; the in-process per-uid shard mutex
// in dal.WithUserPageLock provides the same-user serialization that MySQL's
// SELECT ... FOR UPDATE provides in production. The schema is created with
// SQLite-native DDL because the generated model tags carry MySQL-only
// `CHARACTER SET` clauses that AutoMigrate cannot run on SQLite. No external
// MySQL/Redis and no third-party credential are involved.
func newSQLiteSpace(t *testing.T) *gorm.DB {
	t.Helper()
	originalQ := dal.Q
	dsn := filepath.Join(t.TempDir(), "space.db")
	gdb, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		t.Fatalf("get sql db: %v", err)
	}
	// A single connection makes the SQLite harness serialize all SQL at the
	// driver level, exactly mirroring the per-user serialization the shard
	// mutex + MySQL user-row lock provide in production. With a pool,
	// SQLite's database-wide writer lock can surface SQLITE_BUSY under the
	// mixed cross-user join/sort/revoke storm; the workload itself is fully
	// exercised through the real transaction and locking code paths.
	sqlDB.SetMaxOpenConns(1)
	sqlDB.SetMaxIdleConns(1)
	t.Cleanup(func() {
		dal.Q = originalQ
		_ = sqlDB.Close()
	})

	ddl := []string{
		`CREATE TABLE user (
			id INTEGER PRIMARY KEY,
			display_name TEXT NOT NULL DEFAULT '',
			username TEXT NOT NULL DEFAULT '',
			email TEXT NOT NULL DEFAULT '',
			avatar TEXT NOT NULL DEFAULT '',
			status INTEGER NOT NULL DEFAULT 0,
			last_login_date DATETIME NOT NULL,
			provider TEXT NOT NULL DEFAULT '',
			external_id TEXT NOT NULL DEFAULT '',
			ip_info TEXT NOT NULL DEFAULT '',
			is_admin INTEGER NOT NULL DEFAULT 0,
			suspended_at DATETIME,
			deleted_at DATETIME,
			created_at DATETIME,
			updated_at DATETIME
		)`,
		`CREATE UNIQUE INDEX uk_provider_external_id ON user(provider, external_id)`,
		`CREATE TABLE unique_pid (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			pid TEXT NOT NULL,
			uid INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME,
			updated_at DATETIME
		)`,
		`CREATE UNIQUE INDEX uk_unique_pid_pid ON unique_pid(pid)`,
		`CREATE TABLE page (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			uid INTEGER NOT NULL DEFAULT 0,
			pid TEXT NOT NULL,
			readonly_pid TEXT NOT NULL DEFAULT '',
			edit_pid TEXT NOT NULL DEFAULT '',
			admin_pid TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			brief TEXT NOT NULL DEFAULT '',
			content TEXT NOT NULL DEFAULT '[]',
			version INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME,
			updated_at DATETIME
		)`,
		`CREATE UNIQUE INDEX uk_page_pid ON page(pid)`,
		`CREATE INDEX idx_page_readonly_pid ON page(readonly_pid)`,
		`CREATE INDEX idx_page_edit_pid ON page(edit_pid)`,
		`CREATE INDEX idx_page_admin_pid ON page(admin_pid)`,
		`CREATE TABLE user_page (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			uid INTEGER NOT NULL,
			pid TEXT NOT NULL,
			sort INTEGER NOT NULL DEFAULT 0,
			deleted_at DATETIME,
			created_at DATETIME,
			updated_at DATETIME
		)`,
		`CREATE UNIQUE INDEX uk_uid_pid ON user_page(uid, pid)`,
	}
	for _, stmt := range ddl {
		if err := gdb.Exec(stmt).Error; err != nil {
			t.Fatalf("create sqlite schema: %v\nstmt: %s", err, stmt)
		}
	}

	dal.Q = query.Use(gdb)
	return gdb
}

func mustCreateUser(t *testing.T, gdb *gorm.DB, uid int64, name string) {
	t.Helper()
	now := time.Unix(100, 0)
	if err := gdb.Create(&model.User{
		ID: uid, DisplayName: name, Username: name, Email: name + "@example.com",
		Avatar: "", Status: 0, LastLoginDate: now, Provider: "test", ExternalID: name,
		IPInfo: "", IsAdmin: 0, CreatedAt: &now, UpdatedAt: &now,
	}).Error; err != nil {
		t.Fatalf("create user %d: %v", uid, err)
	}
}

func mustCreatePage(t *testing.T, gdb *gorm.DB, ownerUID int64, pid, roPid, editPid, adminPid, title string) {
	t.Helper()
	now := time.Unix(100, 0)
	if err := gdb.Create(&model.Page{
		UID: ownerUID, Pid: pid, ReadonlyPid: roPid, EditPid: editPid, AdminPid: adminPid,
		Title: title, Brief: "brief", Content: "[]", Version: 0, CreatedAt: &now, UpdatedAt: &now,
	}).Error; err != nil {
		t.Fatalf("create page %s: %v", pid, err)
	}
}

// seedSpaceEntries writes member rows directly, simulating a space that
// already contains the given ordered entries.
func seedSpaceEntries(t *testing.T, gdb *gorm.DB, uid int64, pids []string) {
	t.Helper()
	now := time.Unix(100, 0)
	rows := make([]*model.UserPage, 0, len(pids))
	for i, pid := range pids {
		rows = append(rows, &model.UserPage{UID: uid, Pid: pid, Sort: int64(i), CreatedAt: &now, UpdatedAt: &now})
	}
	if err := gdb.Create(&rows).Error; err != nil {
		t.Fatalf("seed entries: %v", err)
	}
}

func spaceEntryPids(t *testing.T, gdb *gorm.DB, uid int64) []string {
	t.Helper()
	var got []string
	if err := gdb.Model(&model.UserPage{}).Where("uid = ?", uid).Order("sort asc, id asc").Pluck("pid", &got).Error; err != nil {
		t.Fatalf("load entries: %v", err)
	}
	return got
}

func countUserPageRows(t *testing.T, gdb *gorm.DB, uid int64, pid string) int64 {
	t.Helper()
	var count int64
	if err := gdb.Model(&model.UserPage{}).Where("uid = ? AND pid = ?", uid, pid).Count(&count).Error; err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return count
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func reverseStrings(in []string) []string {
	out := append([]string(nil), in...)
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// testToken builds a ValidPageID-compliant id (prefix + Base58 suffix) for
// index i, so ids passed through the API validation path (add/remove shared)
// are accepted just like generator-produced links.
func testToken(prefix string, i int) string {
	const alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
	if i <= 0 {
		return prefix + "1"
	}
	var buf []byte
	for i > 0 {
		buf = append(buf, alphabet[i%len(alphabet)])
		i /= len(alphabet)
	}
	for l, r := 0, len(buf)-1; l < r; l, r = l+1, r-1 {
		buf[l], buf[r] = buf[r], buf[l]
	}
	return prefix + string(buf)
}

// formatPid is kept as the descriptive name used across the suite; it now
// produces the same Base58-safe tokens as testToken.
func formatPid(prefix string, i int) string {
	return testToken(prefix, i)
}

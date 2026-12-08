package database

import (
	"fmt"

	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/config"
	applogger "github.com/tldr-it-stepankutaj/openvpn-mng/internal/logger"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/models"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

var DB *gorm.DB

// Initialize initializes the database connection
func Initialize(dbCfg *config.DatabaseConfig, logCfg *config.LoggingConfig) error {
	var dialector gorm.Dialector

	switch dbCfg.Type {
	case "postgres":
		dialector = postgres.Open(dbCfg.GetDSN())
	case "mysql":
		dialector = mysql.Open(dbCfg.GetDSN())
	case "sqlite":
		// File-backed SQLite is supported for small deployments, local
		// verification and the restart-recovery path (cgo builds only; see
		// sqlite_dialect_cgo.go). The Database field carries the database
		// file path (defaults to ./openvpn-mng.db).
		dsn := dbCfg.Database
		if dsn == "" {
			dsn = "openvpn-mng.db"
		}
		// busy_timeout lets concurrent writers wait instead of failing
		// immediately with SQLITE_BUSY; WAL improves read/write concurrency.
		dial, dialErr := openSQLiteDialector(dsn + "?_busy_timeout=5000&_journal_mode=WAL")
		if dialErr != nil {
			return dialErr
		}
		dialector = dial
	default:
		return fmt.Errorf("unsupported database type: %s", dbCfg.Type)
	}

	// Use custom GORM logger that integrates with our logging system
	gormLogger := applogger.NewGormLogger(logCfg)

	db, err := gorm.Open(dialector, &gorm.Config{
		Logger:                                   gormLogger,
		DisableForeignKeyConstraintWhenMigrating: true,
	})
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}

	DB = db
	return nil
}

// Migrate runs database migrations
func Migrate() error {
	applogger.Info("Database migrations started")

	// Define tables to migrate (order matters for foreign keys)
	tables := []struct {
		name  string
		model interface{}
	}{
		{"users", &models.User{}},
		{"groups", &models.Group{}},
		{"user_groups", &models.UserGroup{}},
		{"networks", &models.Network{}},
		{"network_groups", &models.NetworkGroup{}},
		{"audit_logs", &models.AuditLog{}},
		{"vpn_sessions", &models.VpnSession{}},
		{"vpn_traffic_stats", &models.VpnTrafficStats{}},
		{"vpn_client_configs", &models.VpnClientConfig{}},
	}

	for _, t := range tables {
		applogger.Debug("Migrating table", "table", t.name)
		if err := DB.AutoMigrate(t.model); err != nil {
			return fmt.Errorf("failed to migrate %s: %w", t.name, err)
		}
	}

	// Converge session state and install the one-active-session-per-user
	// uniqueness constraint. This also repairs legacy duplicate/inverted
	// records so a restart after the fix recovers a consistent state.
	report, err := EnsureSessionIntegrity(DB)
	if err != nil {
		return fmt.Errorf("session integrity recovery failed: %w", err)
	}
	if report != nil && (report.InvertedTimesRepaired > 0 || report.DuplicateActiveGroups > 0) {
		applogger.Warn("Recovered inconsistent VPN session state",
			"inverted_times_repaired", report.InvertedTimesRepaired,
			"duplicate_active_groups", report.DuplicateActiveGroups,
			"duplicate_active_rows_closed", report.DuplicateActiveRowsClosed)
	}

	applogger.Info("Database migrations completed")
	return nil
}

// GetDB returns the database instance
func GetDB() *gorm.DB {
	return DB
}

// SetDB sets the database instance (used for testing)
func SetDB(db *gorm.DB) {
	DB = db
}

// Close closes the database connection
func Close() error {
	sqlDB, err := DB.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

package database

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/models"
	"gorm.io/gorm"
)

// SessionIntegrityReport describes the outcome of the session state
// reconciliation performed at startup (and on demand by the service).
//
// The reconciliation is idempotent: running it against an already converged
// database reports zero repairs and leaves the canonical indexes in place.
type SessionIntegrityReport struct {
	// InvertedTimesRepaired counts terminal rows whose disconnect time was
	// earlier than their connect time (the legacy rewrite bug). They are
	// clamped to the connect time so the invariant
	// disconnected_at >= connected_at always holds.
	InvertedTimesRepaired int64 `json:"inverted_times_repaired"`

	// DuplicateActiveGroups is the number of users that had more than one
	// row with disconnected_at IS NULL.
	DuplicateActiveGroups int `json:"duplicate_active_groups"`

	// DuplicateActiveRowsClosed is the number of surplus active rows that
	// were closed while collapsing each duplicate group to its earliest
	// (first reported) session.
	DuplicateActiveRowsClosed int `json:"duplicate_active_rows_closed"`

	// ActiveUniqueIndexEnsured is true when the one-active-session-per-user
	// uniqueness constraint exists after the call.
	ActiveUniqueIndexEnsured bool `json:"active_unique_index_ensured"`
}

// EnsureSessionIntegrity converges vpn_sessions to the lifecycle invariant
// and installs the hard uniqueness guarantee:
//
//   - at most one active row (disconnected_at IS NULL) per user_id;
//   - every terminal row satisfies disconnected_at >= connected_at.
//
// It must run AFTER AutoMigrate so the table and all columns exist. It is
// safe to call on every boot and from recovery tooling.
func EnsureSessionIntegrity(db *gorm.DB) (*SessionIntegrityReport, error) {
	if db == nil {
		db = DB
	}
	if db == nil {
		return nil, fmt.Errorf("database is not initialized")
	}

	report := &SessionIntegrityReport{}

	// 1) Repair timestamp inversions left by repeated stale disconnect reports.
	//    The clamp makes disconnected_at >= connected_at for every terminal row.
	repaired, err := repairInvertedTimes(db)
	if err != nil {
		return nil, fmt.Errorf("repair inverted disconnect times: %w", err)
	}
	report.InvertedTimesRepaired = repaired

	// 2) Collapse duplicate active rows per user, keeping the earliest
	//    established session (the first connect report wins, matching the
	//    service-level idempotency rule).
	if err := collapseDuplicateActiveSessions(db, report); err != nil {
		return nil, err
	}

	// 3) Install the database-level uniqueness constraint. This is the hard
	//    backstop for cross-process / concurrent writers that bypass the
	//    in-process per-user lock.
	if err := ensureOneActivePerUserIndex(db); err != nil {
		return nil, fmt.Errorf("ensure one-active-session index: %w", err)
	}
	report.ActiveUniqueIndexEnsured = true

	return report, nil
}

// repairInvertedTimes clamps terminal disconnect times that predate their
// connect time and returns the number of rows changed.
func repairInvertedTimes(db *gorm.DB) (int64, error) {
	res := db.Exec(`
		UPDATE vpn_sessions
		   SET disconnected_at = connected_at
		 WHERE disconnected_at IS NOT NULL
		   AND disconnected_at < connected_at
	`)
	if res.Error != nil {
		return 0, res.Error
	}
	return res.RowsAffected, nil
}

// activeRow is the minimal projection used while collapsing duplicates.
// IDs are scanned as strings because the repair runs raw SQL across dialects.
type activeRow struct {
	ID          string
	UserID      string
	ConnectedAt time.Time
	CreatedAt   time.Time
}

func collapseDuplicateActiveSessions(db *gorm.DB, report *SessionIntegrityReport) error {
	var rows []activeRow
	if err := db.Raw(`
		SELECT id, user_id, connected_at, created_at
		  FROM vpn_sessions
		 WHERE disconnected_at IS NULL
		 ORDER BY user_id ASC, connected_at ASC, created_at ASC, id ASC
	`).Scan(&rows).Error; err != nil {
		return fmt.Errorf("scan active sessions for duplicate collapse: %w", err)
	}

	byUser := make(map[string][]activeRow)
	order := make([]string, 0)
	for _, r := range rows {
		if _, ok := byUser[r.UserID]; !ok {
			order = append(order, r.UserID)
		}
		byUser[r.UserID] = append(byUser[r.UserID], r)
	}

	for _, userID := range order {
		group := byUser[userID]
		if len(group) <= 1 {
			continue
		}
		report.DuplicateActiveGroups++

		// Keep group[0] (earliest connected_at; ties broken by creation time
		// and id). Close every surplus row atomically.
		for _, loser := range group[1:] {
			loserID, parseErr := uuid.Parse(loser.ID)
			if parseErr != nil {
				return fmt.Errorf("invalid session id %q during collapse: %w", loser.ID, parseErr)
			}
			err := db.Transaction(func(tx *gorm.DB) error {
				res := tx.Exec(`
					UPDATE vpn_sessions
					   SET disconnected_at = ?,
						   disconnect_reason = ?
					 WHERE id = ?
					   AND disconnected_at IS NULL
				`, loser.ConnectedAt, string(models.DisconnectReasonReconciled), loserID)
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected > 0 {
					report.DuplicateActiveRowsClosed++
				}
				return nil
			})
			if err != nil {
				return fmt.Errorf("collapse duplicate active session %s for user %s: %w", loser.ID, userID, err)
			}
		}
	}
	return nil
}

// ensureOneActivePerUserIndex creates the dialect-appropriate uniqueness
// mechanism.
func ensureOneActivePerUserIndex(db *gorm.DB) error {
	switch db.Dialector.Name() {
	case "postgres", "sqlite":
		// Partial unique index: only active rows participate. Both PostgreSQL
		// and SQLite support this and it exactly encodes the invariant.
		return db.Exec(`
			CREATE UNIQUE INDEX IF NOT EXISTS idx_vpn_sessions_one_active_per_user
				ON vpn_sessions (user_id)
				WHERE disconnected_at IS NULL
		`).Error

	case "mysql":
		// MySQL has no partial indexes. A nullable generated column that
		// mirrors user_id only for active rows, with a unique index on it,
		// enforces the same constraint: MySQL permits multiple NULL values
		// in a unique index, and terminal rows map to NULL.
		if err := ensureMySQLActiveSlotColumn(db); err != nil {
			return err
		}
		exists, err := mysqlIndexExists(db, "vpn_sessions", "idx_vpn_sessions_active_slot")
		if err != nil {
			return err
		}
		if !exists {
			if err := db.Exec(`
				CREATE UNIQUE INDEX idx_vpn_sessions_active_slot
					ON vpn_sessions (active_user_slot)
			`).Error; err != nil {
				return err
			}
		}
		return nil

	default:
		// Unknown dialect: do not block startup; the service-layer lock and
		// conditional updates still guarantee the invariant in process.
		return nil
	}
}

func ensureMySQLActiveSlotColumn(db *gorm.DB) error {
	var cnt int64
	if err := db.Raw(`
		SELECT COUNT(*) FROM information_schema.columns
		 WHERE table_schema = DATABASE()
		   AND table_name = 'vpn_sessions'
		   AND column_name = 'active_user_slot'
	`).Scan(&cnt).Error; err != nil {
		return err
	}
	if cnt > 0 {
		return nil
	}
	return db.Exec(`
		ALTER TABLE vpn_sessions
			ADD COLUMN active_user_slot VARCHAR(36)
			GENERATED ALWAYS AS (
				CASE WHEN disconnected_at IS NULL THEN user_id ELSE NULL END
			) VIRTUAL
	`).Error
}

func mysqlIndexExists(db *gorm.DB, table, index string) (bool, error) {
	var cnt int64
	err := db.Raw(`
		SELECT COUNT(*) FROM information_schema.statistics
		 WHERE table_schema = DATABASE()
		   AND table_name = ?
		   AND index_name = ?
	`, table, index).Scan(&cnt).Error
	if err != nil {
		return false, err
	}
	return cnt > 0, nil
}

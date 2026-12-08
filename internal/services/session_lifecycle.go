package services

import (
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/database"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/dto"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/models"
)

// Lifecycle errors. Handlers map these to HTTP status codes; tests assert
// on them directly.
var (
	// ErrInvalidSessionReport means the report payload fails validation
	// (missing user/IP or negative counters).
	ErrInvalidSessionReport = errors.New("invalid vpn session report")
	// ErrInvalidDisconnectTime means disconnected_at is earlier than the
	// session connected_at. The report is rejected without any write.
	ErrInvalidDisconnectTime = errors.New("disconnected_at must not be earlier than connected_at")
)

// sessionLockShards bounds the number of mutexes and keeps serialization
// granularity per user: all lifecycle writes for the same user hash to the
// same shard and are therefore ordered. Different users may share a shard,
// which only costs a little extra serialization.
const sessionLockShards = 64

var sessionLocks = func() [sessionLockShards]*sync.Mutex {
	var locks [sessionLockShards]*sync.Mutex
	for i := range locks {
		locks[i] = &sync.Mutex{}
	}
	return locks
}()

// lockUser serializes all connect/disconnect processing for one user within
// this process. The database unique index (see database.EnsureSessionIntegrity)
// is the cross-process hard guarantee; this lock makes the check-then-act
// sequences linearizable in the common single-process deployment and under
// the race-enabled test harness.
func lockUser(userID uuid.UUID) func() {
	h := fnv.New32a()
	_, _ = h.Write(userID[:])
	mu := sessionLocks[h.Sum32()%sessionLockShards]
	mu.Lock()
	return mu.Unlock
}

// isUniqueConstraintViolation reports whether err is a uniqueness violation
// on the active-session constraint (dialect-agnostic via GORM's translated
// error where available, with string fallbacks for SQLite/MySQL/Postgres).
func isUniqueConstraintViolation(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate entry") ||
		strings.Contains(msg, "uniqueness violation") ||
		strings.Contains(msg, "duplicate key value")
}

// CreateReport is the convergent connect entry point. It preserves the
// historical Create signature used by handlers and tests while adding the
// idempotency/one-active-session guarantees:
//
//   - An exact re-delivery of the same connect report returns the original
//     session (never a second row), even if that session has already been
//     disconnected by a racing/late disconnect.
//   - A new connect report while the user already has an active session is a
//     duplicate/late connect for the same single VPN slot: the first
//     established session is returned and no second active record is created
//     (and the existing session is never deleted or lost).
//   - Only when no active session exists (and the report is not a replay) is
//     a new row inserted. A uniqueness race with another writer is resolved
//     by re-reading the canonical active row.
func (s *VpnSessionService) Create(req *dto.CreateVpnSessionRequest) (*models.VpnSession, error) {
	if req == nil || req.UserID == uuid.Nil || strings.TrimSpace(req.VpnIP) == "" {
		return nil, fmt.Errorf("%w: user_id and vpn_ip are required", ErrInvalidSessionReport)
	}

	connectedAt := req.ConnectedAt
	if connectedAt.IsZero() {
		// The HTTP DTO marks connected_at required; this only protects
		// direct service callers from producing a zero connection time.
		connectedAt = time.Now().UTC()
	}

	unlock := lockUser(req.UserID)
	defer unlock()

	db := database.GetDB()
	var canonical *models.VpnSession

	err := db.Transaction(func(tx *gorm.DB) error {
		// 1) Exact replay of the same connect event (same fingerprint).
		var replay models.VpnSession
		findErr := tx.Where("user_id = ? AND vpn_ip = ? AND client_ip = ? AND connected_at = ?",
			req.UserID, strings.TrimSpace(req.VpnIP), strings.TrimSpace(req.ClientIP), connectedAt).
			Order("created_at ASC, id ASC").
			First(&replay).Error
		if findErr == nil {
			canonical = &replay
			return nil
		}
		if !errors.Is(findErr, gorm.ErrRecordNotFound) {
			return findErr
		}

		// 2) Occupied active slot: coalesce onto the first session for the
		//    user. This is the core "same user, at most one active session"
		//    rule for duplicate/late connect reports.
		var active models.VpnSession
		findErr = tx.Where("user_id = ? AND disconnected_at IS NULL", req.UserID).
			Order("connected_at ASC, created_at ASC, id ASC").
			First(&active).Error
		if findErr == nil {
			canonical = &active
			return nil
		}
		if !errors.Is(findErr, gorm.ErrRecordNotFound) {
			return findErr
		}

		// 3) Genuine new connection: insert the canonical row.
		session := &models.VpnSession{
			UserID:        req.UserID,
			VpnIP:         strings.TrimSpace(req.VpnIP),
			ClientIP:      strings.TrimSpace(req.ClientIP),
			ConnectedAt:   connectedAt,
			BytesReceived: 0,
			BytesSent:     0,
		}
		if createErr := tx.Create(session).Error; createErr != nil {
			if isUniqueConstraintViolation(createErr) {
				// Another process/writer won the active-slot race. Re-read
				// and coalesce instead of surfacing a failure.
				var winner models.VpnSession
				if readErr := tx.Where("user_id = ? AND disconnected_at IS NULL", req.UserID).
					First(&winner).Error; readErr == nil {
					canonical = &winner
					return nil
				}
			}
			return createErr
		}
		canonical = session
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Reload with the user preloaded so the response shape matches the
	// original Create/GetByID behavior.
	return s.GetByID(canonical.ID)
}

// DisconnectReport is the convergent disconnect entry point. It is fully
// idempotent and atomic:
//
//   - A report with disconnected_at < connected_at is rejected with
//     ErrInvalidDisconnectTime and NOTHING is written (the session stays
//     active with its previous counters).
//   - The first legal report performs the active -> terminal transition via
//     a conditional UPDATE (disconnected_at IS NULL), so exactly one
//     transition can ever happen. All fields are written in one transaction;
//     a failure rolls the whole thing back, leaving no half-update.
//   - Repeated legal reports on an already terminal session do not create
//     records or re-run the transition. The byte counters take the last
//     legal report's values (last-write-wins on the cumulative totals), and
//     the disconnect time never moves backwards (monotonic max), so a stale
//     duplicate cannot rewrite the terminal timestamp before connect.
//
// Because user usage statistics SUM the session's cumulative byte columns,
// updating the same row in place means repeated reports can never double
// count traffic.
func (s *VpnSessionService) Disconnect(id uuid.UUID, req *dto.UpdateVpnSessionRequest) (*models.VpnSession, error) {
	if req == nil {
		return nil, fmt.Errorf("%w: empty disconnect report", ErrInvalidSessionReport)
	}
	if req.BytesReceived < 0 || req.BytesSent < 0 {
		return nil, fmt.Errorf("%w: byte counters must not be negative", ErrInvalidSessionReport)
	}

	// Resolve the owning user before taking the per-user lock. Loading through
	// the GORM model keeps uuid.UUID scanning on the schema-aware path (a raw
	// scan into uuid.UUID directly hits database/sql's byte-array conversion).
	// The lookup also preserves the historical ErrSessionNotFound contract.
	var ownerSession models.VpnSession
	findOwner := database.GetDB().Select("id", "user_id").Where("id = ?", id).First(&ownerSession).Error
	if errors.Is(findOwner, gorm.ErrRecordNotFound) {
		return nil, ErrSessionNotFound
	}
	if findOwner != nil {
		return nil, findOwner
	}
	owner := ownerSession.UserID

	unlock := lockUser(owner)
	defer unlock()

	disconnectedAt := req.DisconnectedAt
	if disconnectedAt.IsZero() {
		// Defensive default for direct service callers; HTTP binding requires
		// the field.
		disconnectedAt = time.Now().UTC()
	}

	db := database.GetDB()
	var finalID = id

	err := db.Transaction(func(tx *gorm.DB) error {
		var session models.VpnSession
		if err := tx.First(&session, "id = ?", id).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrSessionNotFound
			}
			return err
		}

		// Validation against the persisted connect time. Any inversion is a
		// hard rejection with zero writes.
		if disconnectedAt.Before(session.ConnectedAt) {
			return fmt.Errorf("%w: disconnected_at=%s connected_at=%s",
				ErrInvalidDisconnectTime,
				disconnectedAt.Format(time.RFC3339Nano),
				session.ConnectedAt.Format(time.RFC3339Nano))
		}

		reasonValue := interface{}(nil)
		if req.DisconnectReason != nil {
			r := *req.DisconnectReason
			reasonValue = r
		}

		if session.DisconnectedAt == nil {
			// First legal terminal transition. The conditional predicate is
			// the compare-and-swap that makes the transition exactly-once
			// even under cross-process concurrency.
			res := tx.Model(&models.VpnSession{}).
				Where("id = ? AND disconnected_at IS NULL", id).
				Updates(map[string]interface{}{
					"disconnected_at":   disconnectedAt,
					"bytes_received":    req.BytesReceived,
					"bytes_sent":        req.BytesSent,
					"disconnect_reason": reasonValue,
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				// A concurrent writer closed it first; fall through to the
				// duplicate-reconciliation path inside the same transaction.
				if err := tx.First(&session, "id = ?", id).Error; err != nil {
					return err
				}
			} else {
				finalID = id
				return nil
			}
		}

		// Duplicate / late report on an already terminal session: reconcile
		// to the last legal values without duplicating any record.
		terminalTime := *session.DisconnectedAt
		if disconnectedAt.After(terminalTime) {
			terminalTime = disconnectedAt
		}
		updates := map[string]interface{}{
			"bytes_received":  req.BytesReceived,
			"bytes_sent":      req.BytesSent,
			"disconnected_at": terminalTime,
		}
		if req.DisconnectReason != nil {
			updates["disconnect_reason"] = *req.DisconnectReason
		}
		if err := tx.Model(&models.VpnSession{}).Where("id = ?", id).Updates(updates).Error; err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return s.GetByID(finalID)
}

// RecoverSessionState re-runs the persistent state reconciliation. It is
// invoked at server startup (inside database.Migrate) and is safe to call
// again from ops tooling or tests after a restart: it repairs inverted
// timestamps, collapses legacy duplicate active rows and ensures the unique
// constraint exists. The returned report describes what (if anything) was
// repaired.
func (s *VpnSessionService) RecoverSessionState() (*database.SessionIntegrityReport, error) {
	return database.EnsureSessionIntegrity(database.GetDB())
}

// ReconcileTrafficStats performs the idempotent archival check for one
// session: it returns the sum of the interval deltas already recorded in
// vpn_traffic_stats. The session's authoritative final counters live on the
// vpn_sessions row (last legal disconnect report); this aggregation is the
// drill-down archive and is never added on top of those cumulative counters
// by the usage dashboards, so the same bytes are never counted twice.
func (s *VpnSessionService) ReconcileTrafficStats(sessionID uuid.UUID) (received, sent int64, count int64, err error) {
	type sumRow struct {
		Received int64
		Sent     int64
		Count    int64
	}
	var row sumRow
	err = database.GetDB().Model(&models.VpnTrafficStats{}).
		Select("COALESCE(SUM(bytes_received_delta),0) AS received, COALESCE(SUM(bytes_sent_delta),0) AS sent, COUNT(*) AS count").
		Where("session_id = ?", sessionID).
		Scan(&row).Error
	if err != nil {
		return 0, 0, 0, err
	}
	return row.Received, row.Sent, row.Count, nil
}

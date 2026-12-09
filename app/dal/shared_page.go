package dal

import (
	"context"
	"hash/fnv"
	"slices"
	"sync"

	"forgeturl-server/api/common"
	"forgeturl-server/dal/model"
	"forgeturl-server/dal/query"

	"gorm.io/gorm/clause"
)

// userLockShardCount is fixed so the in-process lock table has bounded,
// predictable memory regardless of how many users are active. Each shard
// serializes every membership/order mutation for the users hashing into it;
// different users still run concurrently when they land on different shards.
const userLockShardCount = 256

// userLockShards is a fixed-size lock array: its memory footprint is constant
// (256 mutexes) and it never grows with traffic, which keeps the long-run
// resident-memory budget independent of the number of users/requests.
var userLockShards [userLockShardCount]sync.Mutex

func userLockFor(uid int64) *sync.Mutex {
	h := fnv.New32a()
	var buf [8]byte
	for i := 0; i < 8; i++ {
		buf[i] = byte(uint64(uid) >> (uint(i) * 8))
	}
	_, _ = h.Write(buf[:])
	return &userLockShards[h.Sum32()%userLockShardCount]
}

// WithUserPageLock runs action inside one transaction while serializing all
// membership/order writes for the same user dimension.
//
// Two layers provide the guarantee:
//
//  1. The in-process shard mutex makes same-user writes strictly sequential
//     inside this process and keeps the guarantee valid on storage engines
//     whose dialect ignores SELECT ... FOR UPDATE (the local SQLite
//     verification harness).
//  2. The stable `user` row is locked with FOR UPDATE inside the transaction,
//     so multiple server processes / instances serialize on the same uid and
//     every later transaction observes the previously committed list.
//
// Lock order is always user row -> page row -> user_page rows (page checks
// take FOR UPDATE inside the action). Revocation takes the page row via its
// UPDATE and never waits on another user's lock, so the ordering is acyclic
// and the mixed join/sort/revoke workload cannot deadlock.
//
// The user row is locked even when the space has no associations, giving every
// operation a stable lock point. Any error returned by action rolls the whole
// transaction back, so no half-updated member or link is ever committed.
func WithUserPageLock(ctx context.Context, uid int64, action func(*query.Query) error) error {
	mu := userLockFor(uid)
	mu.Lock()
	defer mu.Unlock()

	return Q.Transaction(func(tx *query.Query) error {
		u := tx.User
		if _, err := u.WithContext(ctx).Select(u.ID).Where(u.ID.Eq(uid)).Clauses(clause.Locking{Strength: "UPDATE"}).First(); err != nil {
			return transGormErr(err)
		}
		return action(tx)
	})
}

// AppendSharedPage must run inside WithUserPageLock. It returns the full
// ordered id list after the append and whether the id was already a member.
//
// The upsert revives a legacy soft-deleted row: UNIQUE(uid, pid) still
// occupies the key for a soft-deleted record, so a plain INSERT would fail
// with a duplicate key. When the entry already exists (including a revived
// row) its position is left untouched, so duplicate joins neither create
// duplicates nor reorder the list.
func (*userPageImpl) AppendSharedPage(ctx context.Context, uid int64, pid string, tx *query.Query) ([]string, bool, error) {
	u := tx.UserPage
	rows, err := u.WithContext(ctx).Select(u.Pid, u.Sort).Where(u.UID.Eq(uid)).Order(u.Sort.Asc(), u.ID.Asc()).Find()
	if err != nil {
		return nil, false, transGormErr(err)
	}
	ids := make([]string, 0, len(rows)+1)
	var next int64
	already := false
	for _, row := range rows {
		ids = append(ids, row.Pid)
		if row.Sort >= next {
			next = row.Sort + 1
		}
		if row.Pid == pid {
			already = true
		}
	}
	if already {
		return ids, true, nil
	}
	err = u.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "uid"}, {Name: "pid"}},
		DoUpdates: clause.Assignments(map[string]interface{}{"deleted_at": nil, "sort": next}),
	}).Create(&model.UserPage{UID: uid, Pid: pid, Sort: next})
	if err != nil {
		return nil, false, transGormErr(err)
	}
	return append(ids, pid), false, nil
}

// ReconcilePageOrder applies a client ordering against the server's current
// authoritative member list.
//
//   - checkBase=true (new clients): base must equal the current complete list
//     exactly (same ids and order). Any concurrent join/remove/reorder since
//     the client loaded the list makes it stale -> ErrConflict (HTTP 409) and
//     the caller must refresh; nothing is written.
//   - checkBase=false (legacy clients): the submitted ids define the new
//     order for the entries the client knows. Existing entries absent from
//     the request are preserved at the tail instead of being deleted, so an
//     old list can never overwrite a concurrently joined entry.
//
// Duplicate ids in the request are rejected as bad request because an order
// list must be a permutation of distinct entries.
func ReconcilePageOrder(current, requested, base []string, checkBase bool) ([]string, error) {
	if checkBase && !slices.Equal(current, base) {
		return nil, common.ErrConflict("space changed; refresh before sorting")
	}
	seen := make(map[string]bool, len(requested))
	result := make([]string, 0, len(current)+len(requested))
	for _, id := range requested {
		if seen[id] {
			return nil, common.ErrBadRequest("duplicate page id")
		}
		seen[id] = true
		result = append(result, id)
	}
	for _, id := range current {
		if !seen[id] {
			result = append(result, id)
		}
	}
	return result, nil
}

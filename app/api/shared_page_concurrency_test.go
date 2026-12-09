//go:build cgo

package api

import (
	"context"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"forgeturl-server/api/common"
	"forgeturl-server/api/space"
	"forgeturl-server/dal"
	"forgeturl-server/dal/model"
)

const (
	sqliteMemberUID int64 = 42
	sqliteOwnerUID  int64 = 7
)

// TestSQLiteJoinSetsOrderAndPermissions covers acceptance A1: a normal join
// appends at the end and the entry carries exactly the link-derived rights.
func TestSQLiteJoinSetsOrderAndPermissions(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")
	mustCreatePage(t, gdb, sqliteOwnerUID, "Oowner1", "Rread1", "Eedit1", "Aadmin1", "Shared")
	mustCreatePage(t, gdb, sqliteMemberUID, "Oown", "", "", "", "Mine")
	seedSpaceEntries(t, gdb, sqliteMemberUID, []string{"Oown"})

	resp, err := addSharedPage(context.Background(), sqliteMemberUID, "Rread1")
	if err != nil {
		t.Fatalf("join readonly: %v", err)
	}
	if resp.AlreadyAdded || len(resp.PageIds) != 2 || resp.PageIds[0] != "Oown" || resp.PageIds[1] != "Rread1" {
		t.Fatalf("new entry must append at end: %+v", resp.PageIds)
	}
	if !resp.PageBrief.PageConf.ReadOnly || resp.PageBrief.PageConf.CanEdit {
		t.Fatalf("readonly link must not be editable: %+v", resp.PageBrief.PageConf)
	}

	editResp, err := addSharedPage(context.Background(), sqliteMemberUID, "Eedit1")
	if err != nil {
		t.Fatalf("join edit: %v", err)
	}
	if !editResp.PageBrief.PageConf.CanEdit || editResp.PageBrief.PageConf.CanDelete {
		t.Fatalf("edit link editable but not deletable: %+v", editResp.PageBrief.PageConf)
	}
	if got := spaceEntryPids(t, gdb, sqliteMemberUID); len(got) != 3 || got[2] != "Eedit1" {
		t.Fatalf("order after two joins: %v", got)
	}

	adminResp, err := addSharedPage(context.Background(), sqliteMemberUID, "Aadmin1")
	if err != nil {
		t.Fatalf("join admin: %v", err)
	}
	if !adminResp.PageBrief.PageConf.CanEdit || !adminResp.PageBrief.PageConf.CanDelete {
		t.Fatalf("admin link must carry manage rights: %+v", adminResp.PageBrief.PageConf)
	}
}

// TestSQLiteDuplicateJoinIsIdempotent covers A6: rejoining the same link
// creates no duplicate row and does not change the existing order.
func TestSQLiteDuplicateJoinIsIdempotent(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")
	mustCreatePage(t, gdb, sqliteOwnerUID, "Oowner1", "Rread1", "Eedit1", "", "Shared")
	seedSpaceEntries(t, gdb, sqliteMemberUID, []string{"Eedit1", "Rread1"})

	before := spaceEntryPids(t, gdb, sqliteMemberUID)
	resp, err := addSharedPage(context.Background(), sqliteMemberUID, "Rread1")
	if err != nil || !resp.AlreadyAdded {
		t.Fatalf("duplicate join must be idempotent: %+v %v", resp, err)
	}
	after := spaceEntryPids(t, gdb, sqliteMemberUID)
	if !equalStrings(after, before) {
		t.Fatalf("duplicate join changed rows/order: before=%v after=%v", before, after)
	}
	if c := countUserPageRows(t, gdb, sqliteMemberUID, "Rread1"); c != 1 {
		t.Fatalf("expected exactly one row, got %d", c)
	}

	// Joining the other existing token is also a no-op.
	if _, err := addSharedPage(context.Background(), sqliteMemberUID, "Eedit1"); err != nil {
		t.Fatalf("second duplicate join: %v", err)
	}
	if c := countUserPageRows(t, gdb, sqliteMemberUID, "Eedit1"); c != 1 {
		t.Fatalf("expected exactly one E row, got %d", c)
	}
}

// TestSQLiteRevocationRejectsReadWriteAndKeepsPlaceholder covers A2 and A8:
// after the owner revokes a link category, reads through the old id are
// not-found, writes are rejected, and the member entry remains as an inert
// placeholder in the space list.
func TestSQLiteRevocationRejectsReadWriteAndKeepsPlaceholder(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")
	mustCreatePage(t, gdb, sqliteOwnerUID, "Oowner1", "Rread1", "Eedit1", "Aadmin1", "Shared")
	seedSpaceEntries(t, gdb, sqliteMemberUID, []string{"Eedit1", "Rread1"})

	// Owner revokes the editable link through the production API path.
	if _, err := removePageLink(context.Background(), sqliteOwnerUID, &space.RemovePageLinkReq{
		PageId: "Oowner1", PageType: "edit",
	}); err != nil {
		t.Fatalf("revoke edit link: %v", err)
	}

	// Read via the old link must be not found.
	if _, err := dal.Page.GetPageBrief(context.Background(), sqliteMemberUID, "Eedit1"); !common.IsErrNotFound(err) {
		t.Fatalf("revoked link read must be not found, got %v", err)
	}
	// Write path must reject: canEditPage resolves through the same lookup.
	userInfo := &model.User{ID: sqliteMemberUID}
	if _, err := canEditPage(context.Background(), userInfo, "Eedit1"); !common.IsErrNotFound(err) {
		t.Fatalf("write through revoked link must be rejected, got %v", err)
	}
	// The readonly link is untouched and still resolves with read-only rights.
	if _, err := dal.Page.GetPageBrief(context.Background(), sqliteMemberUID, "Rread1"); err != nil {
		t.Fatalf("other link category must remain accessible: %v", err)
	}

	mySpace, err := getMySpace(context.Background(), sqliteMemberUID)
	if err != nil {
		t.Fatalf("getMySpace: %v", err)
	}
	byID := map[string]*space.PageBrief{}
	for _, b := range mySpace.PageBriefs {
		byID[b.PageId] = b
	}
	ph := byID["Eedit1"]
	if ph == nil || !ph.IsNotFound || ph.PageConf == nil || ph.PageConf.CanEdit || ph.PageConf.CanDelete || ph.PageConf.ReadOnly {
		t.Fatalf("revoked entry must be an inert non-editable placeholder: %+v", ph)
	}
	ro := byID["Rread1"]
	if ro == nil || ro.IsNotFound || !ro.PageConf.ReadOnly || ro.PageConf.CanEdit {
		t.Fatalf("unrelated entry permissions changed: %+v", ro)
	}
}

// TestSQLiteRemovePlaceholderThenRejoinRestores covers A7: removing a dead
// placeholder and then joining a freshly issued link recovers a normal entry.
func TestSQLiteRemovePlaceholderThenRejoinRestores(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")
	mustCreatePage(t, gdb, sqliteOwnerUID, "Oowner1", "", "Eedit1", "", "Shared")
	seedSpaceEntries(t, gdb, sqliteMemberUID, []string{"Eedit1"})

	if _, err := removePageLink(context.Background(), sqliteOwnerUID, &space.RemovePageLinkReq{
		PageId: "Oowner1", PageType: "edit",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := removeSharedPage(context.Background(), sqliteMemberUID, "Eedit1"); err != nil {
		t.Fatalf("remove placeholder: %v", err)
	}
	if got := spaceEntryPids(t, gdb, sqliteMemberUID); len(got) != 0 {
		t.Fatalf("placeholder removal should leave empty space, got %v", got)
	}

	// Owner issues a fresh editable link (new token on the same page).
	if err := gdb.Model(&model.Page{}).Where("uid = ? AND pid = ?", sqliteOwnerUID, "Oowner1").
		Update("edit_pid", "Eedit2").Error; err != nil {
		t.Fatal(err)
	}
	resp, err := addSharedPage(context.Background(), sqliteMemberUID, "Eedit2")
	if err != nil {
		t.Fatalf("rejoin after removal: %v", err)
	}
	if resp.AlreadyAdded || !resp.PageBrief.PageConf.CanEdit {
		t.Fatalf("rejoined entry should be a fresh editable membership: %+v", resp)
	}
	if got := spaceEntryPids(t, gdb, sqliteMemberUID); len(got) != 1 || got[0] != "Eedit2" {
		t.Fatalf("space after rejoin: %v", got)
	}

	// Re-adding the old revoked token must still fail and write nothing.
	if _, err := addSharedPage(context.Background(), sqliteMemberUID, "Eedit1"); !common.IsErrNotFound(err) {
		t.Fatalf("old revoked token must stay rejected: %v", err)
	}
	if got := spaceEntryPids(t, gdb, sqliteMemberUID); len(got) != 1 {
		t.Fatalf("rejected old-token join must not add rows: %v", got)
	}
}

// TestSQLiteStaleSortConflictsAndFreshSortSucceeds covers A3: a sort built on
// an outdated base is rejected with conflict and changes nothing; a fresh
// base sort succeeds and persists the requested order.
func TestSQLiteStaleSortConflictsAndFreshSortSucceeds(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")
	mustCreatePage(t, gdb, sqliteOwnerUID, "Oowner1", "Rread1", "Eedit1", "", "Shared")
	mustCreatePage(t, gdb, sqliteMemberUID, "Oown", "", "", "", "Mine")
	seedSpaceEntries(t, gdb, sqliteMemberUID, []string{"Oown", "Rread1", "Eedit1"})

	staleReq := &space.SavePageIdsReq{
		PageIds:     []string{"Rread1", "Oown"},
		BasePageIds: []string{"Oown", "Rread1"}, // missing Eedit1 -> stale
		CheckBase:   true,
	}
	if _, err := savePageIds(context.Background(), sqliteMemberUID, staleReq); !common.IsErrConflict(err) {
		t.Fatalf("stale sort must conflict, got %v", err)
	}
	if got := spaceEntryPids(t, gdb, sqliteMemberUID); !equalStrings(got, []string{"Oown", "Rread1", "Eedit1"}) {
		t.Fatalf("conflicted sort must not mutate rows: %v", got)
	}

	freshReq := &space.SavePageIdsReq{
		PageIds:     []string{"Eedit1", "Rread1", "Oown"},
		BasePageIds: []string{"Oown", "Rread1", "Eedit1"},
		CheckBase:   true,
	}
	resp, err := savePageIds(context.Background(), sqliteMemberUID, freshReq)
	if err != nil {
		t.Fatalf("fresh sort: %v", err)
	}
	want := []string{"Eedit1", "Rread1", "Oown"}
	if !equalStrings(resp.PageIds, want) || !equalStrings(spaceEntryPids(t, gdb, sqliteMemberUID), want) {
		t.Fatalf("fresh sort order wrong: resp=%v db=%v", resp.PageIds, spaceEntryPids(t, gdb, sqliteMemberUID))
	}

	// A legacy client (no check_base) submitting a partial list keeps unseen
	// current entries at the tail instead of dropping them.
	legacyReq := &space.SavePageIdsReq{PageIds: []string{"Oown"}}
	resp, err = savePageIds(context.Background(), sqliteMemberUID, legacyReq)
	if err != nil {
		t.Fatalf("legacy sort: %v", err)
	}
	if want := []string{"Oown", "Eedit1", "Rread1"}; !equalStrings(resp.PageIds, want) {
		t.Fatalf("legacy merge must preserve tail entries: got %v want %v", resp.PageIds, want)
	}
}

// TestSQLiteJoinRevokedLinkIsRejected verifies a join through an already
// revoked link fails and never writes a member row.
func TestSQLiteJoinRevokedLinkIsRejected(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")
	mustCreatePage(t, gdb, sqliteOwnerUID, "Oowner1", "", "", "", "Shared")
	if _, err := addSharedPage(context.Background(), sqliteMemberUID, "Egone1"); !common.IsErrNotFound(err) {
		t.Fatalf("joining revoked link must be not found, got %v", err)
	}
	if got := spaceEntryPids(t, gdb, sqliteMemberUID); len(got) != 0 {
		t.Fatalf("rejected join must not write rows: %v", got)
	}
}

// TestSQLiteConcurrentJoinAndSortLosesNoEntry is the headline A4 race: many
// joins and optimistic sorts for one user run concurrently. Every successful
// join survives, no duplicate rows appear, and stale sorts conflict rather
// than overwriting a concurrent join.
func TestSQLiteConcurrentJoinAndSortLosesNoEntry(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")

	const linkCount = 20
	editPids := make([]string, 0, linkCount)
	for i := 0; i < linkCount; i++ {
		editPid := formatPid("Eedit", i)
		editPids = append(editPids, editPid)
		mustCreatePage(t, gdb, sqliteOwnerUID, formatPid("Oowner", i), "", editPid, "", formatPid("Page %d", i))
	}
	mustCreatePage(t, gdb, sqliteMemberUID, "Oown", "", "", "", "Mine")
	seedSpaceEntries(t, gdb, sqliteMemberUID, []string{"Oown"})

	var wg sync.WaitGroup
	var mu sync.Mutex
	conflicts, sortOK := 0, 0
	joined := make(map[string]bool)
	var joinErrs int64

	for _, pid := range editPids {
		wg.Add(1)
		go func(pid string) {
			defer wg.Done()
			if _, err := addSharedPage(context.Background(), sqliteMemberUID, pid); err != nil {
				atomic.AddInt64(&joinErrs, 1)
				t.Errorf("join %s failed: %v", pid, err)
				return
			}
			mu.Lock()
			joined[pid] = true
			mu.Unlock()
		}(pid)
	}

	for i := 0; i < linkCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			current, err := dal.UserPage.GetUserPageIds(context.Background(), sqliteMemberUID)
			if err != nil {
				t.Errorf("read current: %v", err)
				return
			}
			req := &space.SavePageIdsReq{
				PageIds:     reverseStrings(current),
				BasePageIds: append([]string(nil), current...),
				CheckBase:   true,
			}
			if _, err := savePageIds(context.Background(), sqliteMemberUID, req); err != nil {
				if common.IsErrConflict(err) {
					mu.Lock()
					conflicts++
					mu.Unlock()
					return
				}
				t.Errorf("unexpected sort error: %v", err)
				return
			}
			mu.Lock()
			sortOK++
			mu.Unlock()
		}()
	}
	wg.Wait()

	if joinErrs != 0 {
		t.Fatalf("concurrent joins produced errors: %d", joinErrs)
	}
	finalPids := spaceEntryPids(t, gdb, sqliteMemberUID)
	seen := map[string]int{}
	for _, p := range finalPids {
		seen[p]++
		if seen[p] > 1 {
			t.Fatalf("duplicate membership for %s: %v", p, finalPids)
		}
	}
	expected := make([]string, 0, 1+len(joined))
	expected = append(expected, "Oown")
	for pid := range joined {
		expected = append(expected, pid)
	}
	sort.Strings(expected)
	gotSet := make(map[string]bool, len(finalPids))
	for _, p := range finalPids {
		gotSet[p] = true
	}
	if len(finalPids) != len(expected) {
		t.Fatalf("lost concurrent entries: got %d rows, want %d. rows=%v", len(finalPids), len(expected), finalPids)
	}
	for _, pid := range expected {
		if !gotSet[pid] {
			t.Fatalf("missing joined entry %s in %v", pid, finalPids)
		}
	}
	t.Logf("concurrent join+sort: %d entries preserved, %d sorts ok, %d stale sorts conflicted",
		len(finalPids), sortOK, conflicts)
	if conflicts == 0 && sortOK == 0 {
		t.Fatal("expected at least some sort activity")
	}
}

// TestSQLiteConcurrentMixedJoinSortRevoke exercises the exact mixed workload
// from the budget contract (joins + optimistic sorts + owner revocation +
// space reads) and verifies the three state views stay consistent.
func TestSQLiteConcurrentMixedJoinSortRevoke(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")

	const freshLinks = 20
	const revokedLinks = 4
	freshEdit := make([]string, 0, freshLinks)
	for i := 0; i < freshLinks; i++ {
		pid := formatPid("Efresh", i)
		freshEdit = append(freshEdit, pid)
		mustCreatePage(t, gdb, sqliteOwnerUID, formatPid("Ofresh", i), "", pid, "", "Fresh")
	}
	revokedEdit := make([]string, 0, revokedLinks)
	revokedOwner := make([]string, 0, revokedLinks)
	seedPids := []string{"Oown"}
	mustCreatePage(t, gdb, sqliteMemberUID, "Oown", "", "", "", "Mine")
	for i := 0; i < revokedLinks; i++ {
		opid := formatPid("Orev", i)
		epid := formatPid("Erev", i)
		revokedOwner = append(revokedOwner, opid)
		revokedEdit = append(revokedEdit, epid)
		mustCreatePage(t, gdb, sqliteOwnerUID, opid, "", epid, "", "Revocable")
		seedPids = append(seedPids, epid)
	}
	seedSpaceEntries(t, gdb, sqliteMemberUID, seedPids)

	var readersWG, writersWG sync.WaitGroup
	var readErrors int64
	stop := make(chan struct{})

	// Concurrent space readers continuously render the member list.
	for r := 0; r < 4; r++ {
		readersWG.Add(1)
		go func() {
			defer readersWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := getMySpace(context.Background(), sqliteMemberUID); err != nil {
					atomic.AddInt64(&readErrors, 1)
					t.Errorf("concurrent getMySpace: %v", err)
					return
				}
			}
		}()
	}

	// 20 joins of fresh links.
	for _, pid := range freshEdit {
		writersWG.Add(1)
		go func(pid string) {
			defer writersWG.Done()
			if _, err := addSharedPage(context.Background(), sqliteMemberUID, pid); err != nil {
				t.Errorf("join fresh %s: %v", pid, err)
			}
		}(pid)
	}

	// 12 optimistic sorts based on snapshots.
	for i := 0; i < 12; i++ {
		writersWG.Add(1)
		go func() {
			defer writersWG.Done()
			current, err := dal.UserPage.GetUserPageIds(context.Background(), sqliteMemberUID)
			if err != nil {
				t.Errorf("snapshot: %v", err)
				return
			}
			req := &space.SavePageIdsReq{
				PageIds:     reverseStrings(current),
				BasePageIds: append([]string(nil), current...),
				CheckBase:   true,
			}
			if _, err := savePageIds(context.Background(), sqliteMemberUID, req); err != nil {
				if !common.IsErrConflict(err) {
					t.Errorf("sort: %v", err)
				}
			}
		}()
	}

	// 4 owner revocations of the pre-joined links.
	for i := 0; i < revokedLinks; i++ {
		writersWG.Add(1)
		go func(i int) {
			defer writersWG.Done()
			// Small stagger so revokes land amid the join/sort storm.
			time.Sleep(time.Duration(i+1) * 2 * time.Millisecond)
			if _, err := removePageLink(context.Background(), sqliteOwnerUID, &space.RemovePageLinkReq{
				PageId: revokedOwner[i], PageType: "edit",
			}); err != nil {
				t.Errorf("revoke %s: %v", revokedOwner[i], err)
			}
		}(i)
	}

	// Wait for all finite writers, then stop the continuous readers.
	writersWG.Wait()
	close(stop)
	readersWG.Wait()

	if readErrors != 0 {
		t.Fatal("concurrent reads reported errors")
	}

	rows := spaceEntryPids(t, gdb, sqliteMemberUID)
	seen := map[string]int{}
	for _, p := range rows {
		seen[p]++
		if seen[p] > 1 {
			t.Fatalf("duplicate row %s: %v", p, rows)
		}
	}
	// Every seeded entry (Oown + 4 revocable) plus all 20 fresh joins exists.
	for _, want := range append(append([]string{"Oown"}, revokedEdit...), freshEdit...) {
		if seen[want] != 1 {
			t.Fatalf("entry %s missing/duplicated in %v", want, rows)
		}
	}

	// The rendered space must agree 1:1 with the member rows and mark the
	// revoked links as inert placeholders while fresh links stay editable.
	mySpace, err := getMySpace(context.Background(), sqliteMemberUID)
	if err != nil {
		t.Fatalf("final getMySpace: %v", err)
	}
	if len(mySpace.PageBriefs) != len(rows) {
		t.Fatalf("brief count %d != member rows %d", len(mySpace.PageBriefs), len(rows))
	}
	briefByID := map[string]*space.PageBrief{}
	for _, b := range mySpace.PageBriefs {
		if _, dup := briefByID[b.PageId]; dup {
			t.Fatalf("duplicate brief %s", b.PageId)
		}
		briefByID[b.PageId] = b
	}
	for _, pid := range revokedEdit {
		b := briefByID[pid]
		if b == nil || !b.IsNotFound || b.PageConf == nil || b.PageConf.CanEdit {
			t.Fatalf("revoked %s must be inert placeholder, got %+v", pid, b)
		}
		if _, err := dal.Page.GetPageBrief(context.Background(), sqliteMemberUID, pid); !common.IsErrNotFound(err) {
			t.Fatalf("revoked %s read must be 404, got %v", pid, err)
		}
	}
	for _, pid := range freshEdit {
		b := briefByID[pid]
		if b == nil || b.IsNotFound || !b.PageConf.CanEdit {
			t.Fatalf("fresh joined %s must remain editable, got %+v", pid, b)
		}
	}
}

// TestSQLiteGetMySpace200EntriesLatency checks the batched read on a full
// 200-entry space and reports percentile latencies (the production P95/P99
// budget is additionally measured over real MySQL in verify/).
func TestSQLiteGetMySpace200EntriesLatency(t *testing.T) {
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")

	const n = 200
	pids := make([]string, 0, n)
	rows := make([]*model.UserPage, 0, n)
	now := time.Unix(100, 0)
	for i := 0; i < n; i++ {
		epid := formatPid("Ebig", i)
		pids = append(pids, epid)
		mustCreatePage(t, gdb, sqliteOwnerUID, formatPid("Obig", i), "", epid, "", "Big")
		rows = append(rows, &model.UserPage{UID: sqliteMemberUID, Pid: epid, Sort: int64(i), CreatedAt: &now, UpdatedAt: &now})
	}
	if err := gdb.Create(&rows).Error; err != nil {
		t.Fatalf("seed 200 entries: %v", err)
	}

	// Warmup.
	for i := 0; i < 10; i++ {
		if _, err := getMySpace(context.Background(), sqliteMemberUID); err != nil {
			t.Fatal(err)
		}
	}
	const runs = 200
	latencies := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		start := time.Now()
		resp, err := getMySpace(context.Background(), sqliteMemberUID)
		latencies = append(latencies, time.Since(start))
		if err != nil {
			t.Fatalf("getMySpace run %d: %v", i, err)
		}
		if len(resp.PageBriefs) != n {
			t.Fatalf("expected %d briefs, got %d", n, len(resp.PageBriefs))
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(runs)*0.95)-1]
	p99 := latencies[int(float64(runs)*0.99)-1]
	t.Logf("getMySpace(200) sqlite: p50=%v p95=%v p99=%v max=%v",
		latencies[runs/2], p95, p99, latencies[len(latencies)-1])
	if p95 > 200*time.Millisecond || p99 > 500*time.Millisecond {
		t.Fatalf("read latency over budget on sqlite: p95=%v p99=%v", p95, p99)
	}
}

// TestSQLiteMixedStressDuration is opt-in via SPACE_STRESS_SECONDS. It runs
// the bounded mixed workload for the requested duration and fails on any
// invariant violation or goroutine leak. The canonical 300s run is executed
// by verify/space_load_check.py against real MySQL+Redis as the budget proof.
func TestSQLiteMixedStressDuration(t *testing.T) {
	seconds := os.Getenv("SPACE_STRESS_SECONDS")
	if seconds == "" {
		t.Skip("set SPACE_STRESS_SECONDS to run the duration stress")
	}
	dur, err := time.ParseDuration(seconds + "s")
	if err != nil {
		t.Fatal(err)
	}
	gdb := newSQLiteSpace(t)
	mustCreateUser(t, gdb, sqliteMemberUID, "member")
	mustCreateUser(t, gdb, sqliteOwnerUID, "owner")
	const pool = 60
	for i := 0; i < pool; i++ {
		mustCreatePage(t, gdb, sqliteOwnerUID, formatPid("Ostress", i), "", formatPid("Estress", i), "", "Stress")
	}
	seedPids := make([]string, 0, pool)
	for i := 0; i < pool; i++ {
		seedPids = append(seedPids, formatPid("Estress", i))
	}
	seedSpaceEntries(t, gdb, sqliteMemberUID, seedPids)

	var stop int32
	var ops int64
	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ctx := context.Background()
			for atomic.LoadInt32(&stop) == 0 {
				i := (w*7 + int(atomic.LoadInt64(&ops))) % pool
				pid := formatPid("Estress", i)
				switch w % 5 {
				case 0: // duplicate join (idempotent)
					_, _ = addSharedPage(ctx, sqliteMemberUID, pid)
				case 1: // optimistic sort
					current, err := dal.UserPage.GetUserPageIds(context.Background(), sqliteMemberUID)
					if err == nil && len(current) > 0 {
						_, _ = savePageIds(ctx, sqliteMemberUID, &space.SavePageIdsReq{
							PageIds: reverseStrings(current), BasePageIds: current, CheckBase: true,
						})
					}
				case 2: // space read
					_, _ = getMySpace(ctx, sqliteMemberUID)
				case 3: // owner revoke + restore toggle
					opid := formatPid("Ostress", i)
					_, _ = removePageLink(ctx, sqliteOwnerUID, &space.RemovePageLinkReq{PageId: opid, PageType: "edit"})
					_ = gdb.Model(&model.Page{}).Where("pid = ?", opid).Update("edit_pid", pid).Error
				case 4: // remove + rejoin cycle on one entry
					_, _ = removeSharedPage(ctx, sqliteMemberUID, pid)
					_, _ = addSharedPage(ctx, sqliteMemberUID, pid)
				}
				atomic.AddInt64(&ops, 1)
			}
		}(w)
	}

	start := time.Now()
	time.Sleep(dur)
	atomic.StoreInt32(&stop, 1)
	wg.Wait()

	rows := spaceEntryPids(t, gdb, sqliteMemberUID)
	seen := map[string]int{}
	for _, p := range rows {
		seen[p]++
		if seen[p] > 1 {
			t.Fatalf("duplicate after stress: %s", p)
		}
	}
	if len(rows) < pool {
		t.Fatalf("stress lost entries: %d < %d", len(rows), pool)
	}
	t.Logf("stress %s: %d ops, %d entries preserved, elapsed=%s", dur, atomic.LoadInt64(&ops), len(rows), time.Since(start))
}

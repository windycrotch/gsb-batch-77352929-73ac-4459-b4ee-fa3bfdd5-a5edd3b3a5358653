package tcp

import (
	"bufio"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"drip/internal/shared/mux"
	"drip/internal/shared/protocol"
)

// TestReservationReaperReleasesStalledHandshake proves a reservation that never
// reaches the commit state cannot hold a capacity slot forever.
func TestReservationReaperReleasesStalledHandshake(t *testing.T) {
	t.Parallel()

	_, group := newTestConnectionGroup(t, 1)
	if err := group.ReserveDataSession("stalled"); err != nil {
		t.Fatalf("ReserveDataSession failed: %v", err)
	}
	if got := group.PendingDataSessionCount(); got != 1 {
		t.Fatalf("pending after reserve = %d, want 1", got)
	}

	// Force the reservation into the expired state, then run one sweep.
	group.mu.Lock()
	group.pendingDataSessions["stalled"] = time.Now().Add(-2 * dataHandshakeTimeout)
	group.mu.Unlock()
	group.sweepExpiredReservations(time.Now())

	if got := group.PendingDataSessionCount(); got != 0 {
		t.Fatalf("pending after sweep = %d, want 0", got)
	}

	// The reclaimed slot must be usable by a fresh connection immediately.
	if err := group.ReserveDataSession("replacement"); err != nil {
		t.Fatalf("reservation after expiry failed: %v", err)
	}
}

// TestReservationReaperRunsAutomatically verifies the background loop frees a
// wedged reservation without an explicit sweep.
func TestReservationReaperRunsAutomatically(t *testing.T) {
	t.Parallel()

	_, group := newTestConnectionGroup(t, 1)
	t.Cleanup(group.Close)
	if err := group.ReserveDataSession("wedged"); err != nil {
		t.Fatalf("ReserveDataSession failed: %v", err)
	}
	group.mu.Lock()
	group.pendingDataSessions["wedged"] = time.Now().Add(-2 * dataHandshakeTimeout)
	group.mu.Unlock()

	waitFor(t, func() bool { return group.PendingDataSessionCount() == 0 },
		"background reaper to release the wedged reservation")
}

// TestStalledHandshakeReleasesSlotWithinBudget simulates a peer that reserves a
// slot and then stops reading the ACK. The reservation reaper must free the
// slot so a later legitimate connection is admitted, while the blocked handler
// aborts on its write deadline rather than leaking a goroutine.
func TestStalledHandshakeReleasesSlotWithinBudget(t *testing.T) {
	t.Parallel()

	manager, group := newTestConnectionGroup(t, 1)

	serverEnd, clientEnd := net.Pipe()
	t.Cleanup(func() {
		_ = serverEnd.Close()
		_ = clientEnd.Close()
	})

	req := protocol.DataConnectRequest{
		TunnelID:     group.TunnelID,
		Token:        "token",
		ConnectionID: "stalled-1",
	}
	payload, err := protocol.MarshalJSON(req)
	if err != nil {
		t.Fatal(err)
	}
	// The peer sends its request and then never reads the ACK. Writing happens
	// in a goroutine because net.Pipe writes block until the other side reads;
	// the handler's bufio reader performs that read.
	go func() {
		_ = protocol.WriteFrame(clientEnd, protocol.NewFrame(protocol.FrameTypeDataConnect, payload))
	}()

	handler := NewDataConnectionHandler(
		serverEnd,
		bufio.NewReader(serverEnd),
		"token",
		false,
		manager,
		make(chan struct{}),
		zap.NewNop(),
	)
	done := make(chan error, 1)
	go func() {
		// The handler reads the request frame itself from its own reader.
		frame, readErr := protocol.ReadFrame(handler.reader)
		if readErr != nil {
			done <- readErr
			return
		}
		done <- handler.Handle(frame)
	}()

	waitFor(t, func() bool { return group.PendingDataSessionCount() == 1 },
		"stalled connection to reserve its slot")

	// Expire the reservation out from under the blocked handler. This is the
	// same transition the background reaper performs after dataHandshakeTimeout.
	group.mu.Lock()
	group.pendingDataSessions["stalled-1"] = time.Now().Add(-2 * dataHandshakeTimeout)
	group.mu.Unlock()

	waitFor(t, func() bool { return group.PendingDataSessionCount() == 0 },
		"stalled reservation to be reclaimed within the recovery budget")

	// A healthy connection can now claim the only slot.
	goodConn, resp, goodErrCh := beginDataConnect(t, manager, protocol.DataConnectRequest{
		TunnelID:     group.TunnelID,
		Token:        "token",
		ConnectionID: "healthy-1",
	})
	defer goodConn.Close()
	if !resp.Accepted {
		t.Fatalf("legitimate connection rejected after stalled handshake: %+v", resp)
	}
	peer, err := mux.Server(goodConn, mux.NewClientConfig())
	if err != nil {
		t.Fatalf("mux server failed: %v", err)
	}
	waitFor(t, func() bool { return group.DataSessionCount() == 1 },
		"healthy data session to register")
	// Close the healthy peer so its handler can return after removing the
	// session, rather than blocking for the lifetime of the tunnel.
	_ = peer.Close()
	_ = goodConn.Close()
	if err := waitForDataHandler(t, goodErrCh); err != nil {
		t.Fatalf("healthy handler returned error: %v", err)
	}
	waitFor(t, func() bool { return group.DataSessionCount() == 0 },
		"healthy data session to be removed")

	// The blocked handler must not be leaked. Closing the stalled peer aborts
	// its in-flight ACK write immediately; the write deadline is the backstop
	// that guarantees this even if the peer stays open but never reads.
	_ = clientEnd.Close()
	_ = serverEnd.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked handshake goroutine was not reclaimed")
	}
}

// TestConcurrentReservationsNeverExceedCap asserts that under parallel
// reservation pressure, committed + reserved connections never exceed the cap.
func TestConcurrentReservationsNeverExceedCap(t *testing.T) {
	t.Parallel()

	const cap = 8
	_, group := newTestConnectionGroup(t, cap)

	var wg sync.WaitGroup
	var peak atomic.Int64
	var rejected atomic.Int64

	// samplePeak records the highest in-flight (reserved) occupancy observed.
	samplePeak := func() {
		inflight := int64(group.PendingDataSessionCount())
		for {
			cur := peak.Load()
			if inflight <= cur || peak.CompareAndSwap(cur, inflight) {
				break
			}
		}
	}

	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			id := "c-" + itoa(n)
			if err := group.ReserveDataSession(id); err != nil {
				rejected.Add(1)
				return
			}
			samplePeak()
			// Hold some reservations briefly to create contention, then release.
			time.Sleep(time.Duration(n%5) * time.Millisecond)
			group.ReleaseDataSessionReservation(id)
		}(i)
	}
	wg.Wait()

	if got := peak.Load(); got > cap {
		t.Fatalf("peak in-flight reservations = %d, exceeds cap %d", got, cap)
	}
	if peak.Load() == 0 {
		t.Fatal("no reservations were observed in flight")
	}
	if rejected.Load() == 0 {
		t.Fatal("expected some requests to be rejected at the cap")
	}
	if got := group.PendingDataSessionCount(); got != 0 {
		t.Fatalf("pending after all releases = %d, want 0", got)
	}
}

// TestRejectOverCapCarriesExplicitReason verifies rejected callers receive an
// explicit machine-readable reason rather than a silent disconnect.
func TestRejectOverCapCarriesExplicitReason(t *testing.T) {
	t.Parallel()

	manager, group := newTestConnectionGroup(t, 1)
	serverSession, clientSession := newMuxSessionPair(t)
	t.Cleanup(func() {
		_ = serverSession.Close()
		_ = clientSession.Close()
	})
	group.AddSession("occupied", serverSession)

	conn, resp, _ := beginDataConnect(t, manager, protocol.DataConnectRequest{
		TunnelID:     group.TunnelID,
		Token:        "token",
		ConnectionID: "overflow",
	})
	defer conn.Close()

	if resp.Accepted {
		t.Fatal("overflow connection was accepted")
	}
	if !strings.Contains(resp.Message, "connection_limit_exceeded") {
		t.Fatalf("reject message = %q, want connection_limit_exceeded", resp.Message)
	}
}

// TestCloseReleasesAllSlotsWithoutTouchingReplacementGroup proves that closing
// one tunnel's group returns all of its data slots while a different tunnel
// re-using the same subdomain keeps its own connections intact.
func TestCloseReleasesAllSlotsWithoutTouchingReplacementGroup(t *testing.T) {
	t.Parallel()

	manager := NewConnectionGroupManagerWithMaxDataConns(zap.NewNop(), 4)
	t.Cleanup(manager.Close)

	oldGroup := manager.CreateGroupWithMaxDataConns("shared-sub", "token", nil,
		protocol.TunnelTypeHTTP, 4)
	oldSession, oldPeer := newMuxSessionPair(t)
	t.Cleanup(func() { _ = oldPeer.Close() })
	oldGroup.AddSession("old-data", oldSession)

	// A new client re-registers the same subdomain and gets a distinct group.
	newGroup := manager.CreateGroupWithMaxDataConns("shared-sub", "token", nil,
		protocol.TunnelTypeHTTP, 4)
	newSession, newPeer := newMuxSessionPair(t)
	t.Cleanup(func() { _ = newPeer.Close() })
	newGroup.AddSession("new-data", newSession)

	if oldGroup.TunnelID == newGroup.TunnelID {
		t.Fatal("re-registered tunnel reused the old group ID")
	}

	manager.RemoveGroup(oldGroup.TunnelID)

	if got := oldGroup.DataSessionCount(); got != 0 {
		t.Fatalf("closed group still reports %d data sessions", got)
	}
	if !oldSession.IsClosed() {
		t.Fatal("closing the old group did not close its data session")
	}
	if got := newGroup.DataSessionCount(); got != 1 {
		t.Fatalf("new group data sessions = %d, want 1", got)
	}
	if newSession.IsClosed() {
		t.Fatal("closing the old group incorrectly closed the new group's session")
	}

	// The new tunnel must still have full capacity available.
	if err := newGroup.ReserveDataSession("new-extra"); err != nil {
		t.Fatalf("new tunnel capacity was impaired by old group cleanup: %v", err)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// TestRepeatedConnectDisconnectCyclesReturnToBaseline drives 50 full
// reserve -> commit -> remove cycles (with interleaved aborted reservations)
// and asserts active counts and slot occupancy always return to the empty
// baseline, never growing with the number of cycles.
func TestRepeatedConnectDisconnectCyclesReturnToBaseline(t *testing.T) {
	t.Parallel()

	_, group := newTestConnectionGroup(t, 8)
	t.Cleanup(group.Close)

	baselineActive := group.DataSessionCount()
	baselinePending := group.PendingDataSessionCount()

	for cycle := 0; cycle < 50; cycle++ {
		// An interrupted handshake: reserve, then abandon via release.
		abortedID := "aborted-" + itoa(cycle)
		if err := group.ReserveDataSession(abortedID); err != nil {
			t.Fatalf("cycle %d: reserve aborted session: %v", cycle, err)
		}
		group.ReleaseDataSessionReservation(abortedID)

		// A completed connection: reserve, commit a real session, then drop it.
		committedID := "committed-" + itoa(cycle)
		if err := group.ReserveDataSession(committedID); err != nil {
			t.Fatalf("cycle %d: reserve committed session: %v", cycle, err)
		}
		serverSession, clientSession := newMuxSessionPair(t)
		if err := group.CommitReservedSession(committedID, serverSession); err != nil {
			t.Fatalf("cycle %d: commit: %v", cycle, err)
		}
		if got := group.DataSessionCount(); got != 1 {
			t.Fatalf("cycle %d: active after commit = %d, want 1", cycle, got)
		}
		group.RemoveSession(committedID)
		if !serverSession.IsClosed() {
			t.Fatalf("cycle %d: removed session was not closed", cycle)
		}
		_ = clientSession.Close()

		// Every cycle must return to the empty baseline.
		if got := group.DataSessionCount(); got != baselineActive {
			t.Fatalf("cycle %d: active = %d, want baseline %d", cycle, got, baselineActive)
		}
		if got := group.PendingDataSessionCount(); got != baselinePending {
			t.Fatalf("cycle %d: pending = %d, want baseline %d", cycle, got, baselinePending)
		}
		if got := group.SessionCount(); got != 0 {
			t.Fatalf("cycle %d: total sessions = %d, want 0", cycle, got)
		}
	}
}

// TestDuplicateConnectionIDWhilePendingOnlyOneHoldsSlot proves that when the
// same connection ID appears twice during handshakes, only one reservation can
// exist and the second attempt is rejected rather than doubling occupancy.
func TestDuplicateConnectionIDWhilePendingOnlyOneHoldsSlot(t *testing.T) {
	t.Parallel()

	_, group := newTestConnectionGroup(t, 4)
	if err := group.ReserveDataSession("dup-id"); err != nil {
		t.Fatalf("first reservation failed: %v", err)
	}
	err := group.ReserveDataSession("dup-id")
	if !errors.Is(err, ErrDuplicateDataConnectionID) {
		t.Fatalf("second reservation error = %v, want ErrDuplicateDataConnectionID", err)
	}
	if got := group.PendingDataSessionCount(); got != 1 {
		t.Fatalf("pending count = %d, want exactly 1", got)
	}

	// After the original is released, the ID is available again.
	group.ReleaseDataSessionReservation("dup-id")
	if got := group.PendingDataSessionCount(); got != 0 {
		t.Fatalf("pending after release = %d, want 0", got)
	}
	if err := group.ReserveDataSession("dup-id"); err != nil {
		t.Fatalf("re-reservation after release failed: %v", err)
	}
}

// TestAddSessionRejectsDataSessionOverCap ensures the generic commit path also
// enforces the negotiated cap, while the primary session remains exempt.
func TestAddSessionRejectsDataSessionOverCap(t *testing.T) {
	t.Parallel()

	_, group := newTestConnectionGroup(t, 1)

	primarySession, primaryPeer := newMuxSessionPair(t)
	t.Cleanup(func() { _ = primaryPeer.Close() })
	group.AddSession(primarySessionID, primarySession)

	dataSession, dataPeer := newMuxSessionPair(t)
	t.Cleanup(func() { _ = dataPeer.Close() })
	group.AddSession("the-only-data", dataSession)
	if got := group.DataSessionCount(); got != 1 {
		t.Fatalf("data count = %d, want 1", got)
	}

	// A second data session past the cap must be refused and closed, not stored.
	overflowSession, overflowPeer := newMuxSessionPair(t)
	t.Cleanup(func() { _ = overflowPeer.Close() })
	group.AddSession("overflow-data", overflowSession)
	if got := group.DataSessionCount(); got != 1 {
		t.Fatalf("data count after overflow = %d, still want 1", got)
	}
	if !overflowSession.IsClosed() {
		t.Fatal("overflow session was not closed by the cap guard")
	}
	if _, ok := group.Sessions["overflow-data"]; ok {
		t.Fatal("overflow session was stored despite the cap")
	}
}

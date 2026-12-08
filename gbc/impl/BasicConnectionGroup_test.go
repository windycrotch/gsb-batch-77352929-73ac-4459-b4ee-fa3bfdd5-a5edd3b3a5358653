// MIT License
//
// Copyright (c) 2018 dualface
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package impl

import (
    "sync"
    "testing"
    "time"
)

// callerBudget scales a broadcast-latency assertion for the race detector.
func callerBudget(d time.Duration) time.Duration {
    if raceEnabled {
        return d * 10
    }
    return d
}

// waitUntil polls cond until it returns true or the timeout elapses.
func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) bool {
    t.Helper()
    deadline := time.Now().Add(timeout)
    for time.Now().Before(deadline) {
        if cond() {
            return true
        }
        time.Sleep(time.Millisecond)
    }
    return cond()
}

// TestBroadcastDeliversExactlyOncePerConnection verifies that a single
// broadcast writes the message to every member connection exactly once, even
// when the connection counts are large.
func TestBroadcastDeliversExactlyOncePerConnection(t *testing.T) {
    const n = 64
    g := NewBasicConnectionGroup("exactly-once", nil)
    conns := make([]*fakeConnection, n)
    for i := 0; i < n; i++ {
        conns[i] = newFakeConnection(i)
        if err := g.Add(conns[i]); err != nil {
            t.Fatalf("Add failed: %v", err)
        }
    }
    defer g.Close()

    payload := []byte("room-state-1")
    g.BroadcastWrite(payload)

    for i, c := range conns {
        c := c
        ok := waitUntil(t, 2*time.Second, func() bool { return len(c.sentMessages()) >= 1 })
        if !ok {
            t.Fatalf("connection %d did not receive broadcast", i)
        }
        time.Sleep(20 * time.Millisecond) // allow any duplicate delivery to surface
        msgs := c.sentMessages()
        if len(msgs) != 1 {
            t.Fatalf("connection %d received %d deliveries, want exactly 1", i, len(msgs))
        }
        if string(msgs[0]) != string(payload) {
            t.Fatalf("connection %d received %q", i, msgs[0])
        }
    }
}

// TestBroadcastCallerDoesNotWaitForSlowConnection proves that one blocked
// client cannot stall the broadcast caller or the other clients.
func TestBroadcastCallerDoesNotWaitForSlowConnection(t *testing.T) {
    g := NewBasicConnectionGroup("slow-client", nil)
    defer g.Close()

    slow := newFakeConnection(0)
    slow.blockChan = make(chan struct{})
    defer close(slow.blockChan)

    fast := newFakeConnection(1)
    if err := g.Add(slow); err != nil {
        t.Fatalf("Add slow failed: %v", err)
    }
    if err := g.Add(fast); err != nil {
        t.Fatalf("Add fast failed: %v", err)
    }

    payload := []byte("state")
    start := time.Now()
    g.BroadcastWrite(payload)
    elapsed := time.Since(start)
    if elapsed > callerBudget(50*time.Millisecond) {
        t.Fatalf("BroadcastWrite blocked for %v on a slow client", elapsed)
    }

    if !waitUntil(t, 2*time.Second, func() bool { return len(fast.sentMessages()) == 1 }) {
        t.Fatalf("fast connection did not receive the broadcast while another client was blocked")
    }
}

// TestWriteFailureIsIsolated verifies that a failed write only removes that
// connection and leaves the rest of the group receiving messages.
func TestWriteFailureIsIsolated(t *testing.T) {
    g := NewBasicConnectionGroup("write-failure", nil)
    defer g.Close()

    bad := newFakeConnection(0)
    bad.failWrites = true
    good := newFakeConnection(1)

    if err := g.Add(bad); err != nil {
        t.Fatalf("Add bad failed: %v", err)
    }
    if err := g.Add(good); err != nil {
        t.Fatalf("Add good failed: %v", err)
    }

    g.BroadcastWrite([]byte("a"))
    if !waitUntil(t, 2*time.Second, func() bool { return len(good.sentMessages()) == 1 }) {
        t.Fatalf("healthy connection missed the broadcast after a peer write failed")
    }

    // second broadcast must still reach the healthy connection
    g.BroadcastWrite([]byte("b"))
    if !waitUntil(t, 2*time.Second, func() bool { return len(good.sentMessages()) == 2 }) {
        t.Fatalf("healthy connection stopped receiving after a peer write failed")
    }

    // the failing connection must be evicted and closed by its writer; wait
    // for the writer to finish rather than sampling mid-teardown
    if !waitUntil(t, 2*time.Second, func() bool {
        g.mutex.Lock()
        _, stillPresent := g.connections[bad]
        g.mutex.Unlock()
        return !stillPresent && bad.IsClosed()
    }) {
        t.Fatalf("connection with failed write was not removed and closed")
    }
}

// TestRemovedConnectionReceivesNoFurtherBroadcast verifies the removal
// contract, including repeated removal.
func TestRemovedConnectionReceivesNoFurtherBroadcast(t *testing.T) {
    g := NewBasicConnectionGroup("removal", nil)
    defer g.Close()

    a := newFakeConnection(0)
    b := newFakeConnection(1)
    if err := g.Add(a); err != nil {
        t.Fatalf("Add a: %v", err)
    }
    if err := g.Add(b); err != nil {
        t.Fatalf("Add b: %v", err)
    }

    g.BroadcastWrite([]byte("before"))
    if !waitUntil(t, 2*time.Second, func() bool {
        return len(a.sentMessages()) == 1 && len(b.sentMessages()) == 1
    }) {
        t.Fatalf("initial broadcast not delivered")
    }

    if err := g.Remove(a); err != nil {
        t.Fatalf("Remove a: %v", err)
    }
    // repeated removal must be a safe no-op
    if err := g.Remove(a); err != nil {
        t.Fatalf("second Remove should be safe, got %v", err)
    }

    g.BroadcastWrite([]byte("after"))
    if !waitUntil(t, 2*time.Second, func() bool { return len(b.sentMessages()) == 2 }) {
        t.Fatalf("remaining connection missed the post-removal broadcast")
    }
    time.Sleep(50 * time.Millisecond)
    if len(a.sentMessages()) != 1 {
        t.Fatalf("removed connection received a post-removal broadcast")
    }
}

// TestReconnectDoesNotDoubleDeliver models the reported reconnect bug: a player
// disconnects, the old connection stays in the group carrying the same raw
// message channel, and a new connection for the same player joins.  After the
// old one is evicted, exactly one copy of each broadcast reaches the player.
func TestReconnectDoesNotDoubleDeliver(t *testing.T) {
    g := NewBasicConnectionGroup("reconnect", nil)
    defer g.Close()

    oldConn := newFakeConnection(0)
    if err := g.Add(oldConn); err != nil {
        t.Fatalf("Add old: %v", err)
    }

    // player disconnects; the read loop notices EOF and closes the connection
    oldConn.Close()
    if !waitUntil(t, 2*time.Second, func() bool {
        g.mutex.Lock()
        _, ok := g.connections[oldConn]
        g.mutex.Unlock()
        return !ok
    }) {
        t.Fatalf("disconnected connection was not evicted before reconnect")
    }

    newConn := newFakeConnection(1)
    if err := g.Add(newConn); err != nil {
        t.Fatalf("Add new: %v", err)
    }

    g.BroadcastWrite([]byte("room-state"))
    if !waitUntil(t, 2*time.Second, func() bool { return len(newConn.sentMessages()) == 1 }) {
        t.Fatalf("reconnected client did not receive the broadcast")
    }
    time.Sleep(50 * time.Millisecond)
    if got := len(newConn.sentMessages()); got != 1 {
        t.Fatalf("reconnected client received %d copies, want 1", got)
    }
    if got := len(oldConn.sentMessages()); got != 0 {
        t.Fatalf("dead connection still received %d copies after reconnect", got)
    }

    g.mutex.Lock()
    n := len(g.connections)
    g.mutex.Unlock()
    if n != 1 {
        t.Fatalf("group holds %d connections after reconnect, want 1", n)
    }
}

// TestCloseIsIdempotentAndEvictsConnections verifies Close clears the group and
// can be called repeatedly without panic or deadlock.
func TestCloseIsIdempotentAndEvictsConnections(t *testing.T) {
    g := NewBasicConnectionGroup("close", nil)
    if err := g.Start(); err != nil {
        t.Fatalf("Start: %v", err)
    }

    for i := 0; i < 8; i++ {
        if err := g.Add(newFakeConnection(i)); err != nil {
            t.Fatalf("Add %d: %v", i, err)
        }
    }

    done := make(chan struct{})
    go func() {
        for i := 0; i < 5; i++ {
            if err := g.Close(); err != nil {
                t.Errorf("Close %d: %v", i, err)
            }
        }
        close(done)
    }()

    select {
    case <-done:
    case <-time.After(3 * time.Second):
        t.Fatalf("repeated Close did not return (deadlock)")
    }

    g.mutex.Lock()
    n := len(g.connections)
    g.mutex.Unlock()
    if n != 0 {
        t.Fatalf("group still holds %d connections after Close", n)
    }
}

// TestDisconnectedConnectionIsEvictedWithoutBroadcast verifies that a
// connection reporting its own closure (player disconnect) stops receiving
// broadcasts without the caller having to call Remove.
func TestDisconnectedConnectionIsEvictedWithoutBroadcast(t *testing.T) {
    g := NewBasicConnectionGroup("disconnect", nil)
    defer g.Close()

    c := newFakeConnection(0)
    if err := g.Add(c); err != nil {
        t.Fatalf("Add: %v", err)
    }
    g.BroadcastWrite([]byte("first"))
    if !waitUntil(t, 2*time.Second, func() bool { return len(c.sentMessages()) == 1 }) {
        t.Fatalf("initial broadcast missing")
    }

    // simulate the read loop detecting EOF and closing the connection
    c.Close()
    if !waitUntil(t, 2*time.Second, func() bool {
        g.mutex.Lock()
        _, ok := g.connections[c]
        g.mutex.Unlock()
        return !ok
    }) {
        t.Fatalf("closed connection was not evicted from the group")
    }

    g.BroadcastWrite([]byte("second"))
    time.Sleep(50 * time.Millisecond)
    if len(c.sentMessages()) != 1 {
        t.Fatalf("closed connection received a later broadcast")
    }
}

// TestConcurrentBroadcastAndRemove hammers broadcast and removal concurrently
// to shake out data races and panics (run with -race).
func TestConcurrentBroadcastAndRemove(t *testing.T) {
    g := NewBasicConnectionGroup("concurrent", nil)
    defer g.Close()

    const n = 32
    conns := make([]*fakeConnection, n)
    for i := 0; i < n; i++ {
        conns[i] = newFakeConnection(i)
        conns[i].discard = true
        if err := g.Add(conns[i]); err != nil {
            t.Fatalf("Add %d: %v", i, err)
        }
    }

    var wg sync.WaitGroup
    stop := make(chan struct{})

    for w := 0; w < 4; w++ {
        wg.Add(1)
        go func() {
            defer wg.Done()
            for {
                select {
                case <-stop:
                    return
                default:
                    g.BroadcastWrite([]byte("m"))
                }
            }
        }()
    }

    wg.Add(1)
    go func() {
        defer wg.Done()
        for i := 0; i < n; i++ {
            g.Remove(conns[i])
            g.Remove(conns[i]) // repeated removal must not panic
        }
    }()

    time.Sleep(100 * time.Millisecond)
    close(stop)
    wg.Wait()
}

// TestAddAfterCloseRejected verifies a closed group refuses new connections
// instead of silently accepting an entry that can never be closed.
func TestAddAfterCloseRejected(t *testing.T) {
    g := NewBasicConnectionGroup("add-after-close", nil)
    g.Close()
    if err := g.Add(newFakeConnection(0)); err == nil {
        t.Fatalf("Add on a closed group should fail")
    }
}

// TestBroadcastQueueIsBounded verifies the queue bound: a permanently stalled
// client does not make BroadcastWrite unboundedly slow and the per-connection
// queue never exceeds its configured capacity.
func TestBroadcastQueueIsBounded(t *testing.T) {
    g := NewBasicConnectionGroup("bounded-queue", nil)
    defer g.Close()

    stalled := newFakeConnection(0)
    stalled.blockChan = make(chan struct{})
    defer close(stalled.blockChan)
    if err := g.Add(stalled); err != nil {
        t.Fatalf("Add: %v", err)
    }

    g.mutex.Lock()
    entry := g.connections[stalled]
    g.mutex.Unlock()

    payload := make([]byte, 1024)
    for i := 0; i < connectionQueueSize+64; i++ {
        start := time.Now()
        g.BroadcastWrite(payload)
        if d := time.Since(start); d > callerBudget(20*time.Millisecond) {
            t.Fatalf("broadcast #%d took %v, caller was blocked by a stalled client", i, d)
        }
        if l := len(entry.queue); l > connectionQueueSize {
            t.Fatalf("queue grew to %d, exceeds capacity %d", l, connectionQueueSize)
        }
    }
}

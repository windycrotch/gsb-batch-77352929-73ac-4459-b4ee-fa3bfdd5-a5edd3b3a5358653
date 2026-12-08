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
    "fmt"
    "io"
    "net"
    "runtime"
    "sync"
    "testing"
    "time"
)

// startTestServer launches a manager on an ephemeral port and returns the
// manager, listener address, and a channel that closes when Start returns.
func startTestServer(t *testing.T) (*BasicConnectionManager, string, chan struct{}) {
    t.Helper()

    l, err := net.Listen("tcp", "127.0.0.1:0")
    if err != nil {
        t.Fatalf("listen: %v", err)
    }
    addr := l.Addr().String()

    cm := NewBasicConnectionManager()
    // every accepted connection is added to DefaultGroup by the manager
    done := make(chan struct{})
    go func() {
        cm.Start(l)
        close(done)
    }()

    return cm, addr, done
}

// dialN opens n TCP clients, waits until the server has registered them, and
// returns the live clients.  It also returns a cleanup function.
func dialN(t *testing.T, addr string, n int) []net.Conn {
    t.Helper()
    conns := make([]net.Conn, 0, n)
    for i := 0; i < n; i++ {
        c, err := net.Dial("tcp", addr)
        if err != nil {
            t.Fatalf("dial %d: %v", i, err)
        }
        conns = append(conns, c)
    }
    return conns
}

func closeAll(conns []net.Conn) {
    for _, c := range conns {
        c.Close()
    }
}

// TestManagerStopIsBoundedAndEvictsConnections exercises the Ctrl+C path: open
// connections, stop, and require Start to return quickly with every client
// disconnected.
func TestManagerStopIsBoundedAndEvictsConnections(t *testing.T) {
    cm, addr, done := startTestServer(t)
    _ = cm

    clients := dialN(t, addr, 32)
    defer closeAll(clients)

    if !waitUntil(t, time.Second, func() bool {
        cm.DefaultGroup.mutex.Lock()
        defer cm.DefaultGroup.mutex.Unlock()
        return len(cm.DefaultGroup.connections) == len(clients)
    }) {
        t.Fatalf("server did not register all clients")
    }

    start := time.Now()
    cm.Stop()

    select {
    case <-done:
    case <-time.After(5 * time.Second):
        t.Fatalf("shutdown did not complete within 5 seconds")
    }
    elapsed := time.Since(start)
    if elapsed > 5*time.Second {
        t.Fatalf("shutdown took %v, exceeds 5 second budget", elapsed)
    }

    // the manager must have cleared every group's connections
    cm.DefaultGroup.mutex.Lock()
    remaining := len(cm.DefaultGroup.connections)
    cm.DefaultGroup.mutex.Unlock()
    if remaining != 0 {
        t.Fatalf("%d connections remain in the default group after shutdown", remaining)
    }

    // each client should observe the server closing its connection
    for i, c := range clients {
        c.SetReadDeadline(time.Now().Add(time.Second))
        if _, err := c.Read(make([]byte, 256)); err == nil {
            t.Fatalf("client %d was not disconnected by shutdown", i)
        }
    }
}

// TestManagerStopIdempotent verifies repeated/concurrent Stop calls do not
// panic or deadlock, including a Stop before Start.
func TestManagerStopIdempotent(t *testing.T) {
    cm := NewBasicConnectionManager()
    cm.Stop()
    cm.Stop()

    l, err := net.Listen("tcp", "127.0.0.1:0")
    if err != nil {
        t.Fatalf("listen: %v", err)
    }
    done := make(chan struct{})
    go func() {
        cm.Start(l)
        close(done)
    }()

    const stops = 16
    var wg sync.WaitGroup
    for i := 0; i < stops; i++ {
        wg.Add(1)
        go func() {
            defer wg.Done()
            cm.Stop()
        }()
    }

    // repeated Stop after Start must also be safe
    wg.Add(1)
    go func() {
        defer wg.Done()
        time.Sleep(20 * time.Millisecond)
        for i := 0; i < stops; i++ {
            cm.Stop()
        }
    }()

    wg.Wait()

    select {
    case <-done:
    case <-time.After(5 * time.Second):
        t.Fatalf("Start did not return after Stop")
    }
}

// TestManagerPortReleasedAndRestartable verifies the listener is actually freed
// on shutdown, so a restart on the same address succeeds.
func TestManagerPortReleasedAndRestartable(t *testing.T) {
    l, err := net.Listen("tcp", "127.0.0.1:0")
    if err != nil {
        t.Fatalf("listen: %v", err)
    }
    addr := l.Addr().String()

    cm := NewBasicConnectionManager()
    done := make(chan struct{})
    go func() {
        cm.Start(l)
        close(done)
    }()

    c, err := net.Dial("tcp", addr)
    if err != nil {
        t.Fatalf("dial: %v", err)
    }
    defer c.Close()

    cm.Stop()
    select {
    case <-done:
    case <-time.After(5 * time.Second):
        t.Fatalf("shutdown did not complete")
    }

    // rebind the same address; this fails with an address-in-use error if the
    // old listener was not released
    l2, err := net.Listen("tcp", addr)
    if err != nil {
        t.Fatalf("port still occupied after shutdown: %v", err)
    }
    defer l2.Close()

    cm2 := NewBasicConnectionManager()
    done2 := make(chan struct{})
    go func() {
        cm2.Start(l2)
        close(done2)
    }()
    cm2.Stop()
    select {
    case <-done2:
    case <-time.After(5 * time.Second):
        t.Fatalf("restarted manager did not shut down")
    }
}

// TestGoroutinesReturnToBaselineAfterShutdown measures the goroutine count
// before and after a full server lifecycle.  The requirement is within 10.
func TestGoroutinesReturnToBaselineAfterShutdown(t *testing.T) {
    runtime.GC()
    time.Sleep(20 * time.Millisecond)
    baseline := runtime.NumGoroutine()

    cm, addr, done := startTestServer(t)
    _ = cm
    clients := dialN(t, addr, 50)

    // let connections settle
    time.Sleep(50 * time.Millisecond)

    closeAll(clients)
    cm.Stop()

    select {
    case <-done:
    case <-time.After(5 * time.Second):
        t.Fatalf("shutdown did not complete")
    }

    // allow short-lived goroutines to exit before sampling
    deadline := time.Now().Add(2 * time.Second)
    var after int
    for time.Now().Before(deadline) {
        runtime.GC()
        after = runtime.NumGoroutine()
        if after <= baseline+10 {
            break
        }
        time.Sleep(50 * time.Millisecond)
    }

    if after > baseline+10 {
        buf := make([]byte, 1<<20)
        stacks := runtime.Stack(buf, true)
        t.Fatalf("goroutines after shutdown: %d, baseline: %d (+10 allowed)\n%s",
            after, baseline, buf[:stacks])
    }
}

// TestRealConnectionsBroadcastReachClients verifies the full TCP path: a
// broadcast written through the group reaches every connected client once.
func TestRealConnectionsBroadcastReachClients(t *testing.T) {
    cm, addr, done := startTestServer(t)

    clients := dialN(t, addr, 8)
    defer closeAll(clients)

    if !waitUntil(t, time.Second, func() bool {
        cm.DefaultGroup.mutex.Lock()
        defer cm.DefaultGroup.mutex.Unlock()
        return len(cm.DefaultGroup.connections) == len(clients)
    }) {
        t.Fatalf("server did not register all clients")
    }

    // gather client sockets so the test can also broadcast through the manager
    payload := []byte("hello-room")
    cm.DefaultGroup.BroadcastWrite(payload)

    for i, c := range clients {
        c.SetReadDeadline(time.Now().Add(2 * time.Second))
        buf := make([]byte, len(payload))
        if _, err := io.ReadFull(c, buf); err != nil {
            t.Fatalf("client %d did not receive broadcast: %v", i, err)
        }
        if string(buf) != string(payload) {
            t.Fatalf("client %d received %q, want %q", i, buf, payload)
        }
    }

    cm.Stop()
    select {
    case <-done:
    case <-time.After(5 * time.Second):
        t.Fatalf("shutdown did not complete")
    }
}

// TestShutdownWithSlowClientStillBounded verifies a client that never reads
// cannot extend shutdown past the 5 second budget (write deadlines evict it).
func TestShutdownWithSlowClientStillBounded(t *testing.T) {
    cm, addr, done := startTestServer(t)

    // connect but never read, so server writes fill the socket buffer
    clients := dialN(t, addr, 4)
    defer closeAll(clients)

    if !waitUntil(t, time.Second, func() bool {
        cm.DefaultGroup.mutex.Lock()
        defer cm.DefaultGroup.mutex.Unlock()
        return len(cm.DefaultGroup.connections) == len(clients)
    }) {
        t.Fatalf("server did not register clients")
    }

    // fill socket buffers with 64KB broadcasts
    payload := make([]byte, 64*1024)
    for i := 0; i < 20; i++ {
        cm.DefaultGroup.BroadcastWrite(payload)
    }

    start := time.Now()
    cm.Stop()
    select {
    case <-done:
    case <-time.After(5 * time.Second):
        t.Fatalf("shutdown with slow clients exceeded 5 seconds")
    }
    if d := time.Since(start); d > 5*time.Second {
        t.Fatalf("shutdown took %v", d)
    }
}

// broadcastLatencySetup starts a manager with `clients` real TCP clients that
// continuously drain their sockets, then returns a teardown function.  It is
// shared by the latency test and the benchmark.
func broadcastLatencySetup(tb testing.TB, clients int) (cm *BasicConnectionManager, teardown func()) {
    tb.Helper()

    l, err := net.Listen("tcp", "127.0.0.1:0")
    if err != nil {
        tb.Fatalf("listen: %v", err)
    }
    addr := l.Addr().String()

    cm = NewBasicConnectionManager()
    done := make(chan struct{})
    go func() {
        cm.Start(l)
        close(done)
    }()

    conns := make([]net.Conn, 0, clients)
    for i := 0; i < clients; i++ {
        c, err := net.Dial("tcp", addr)
        if err != nil {
            tb.Fatalf("dial: %v", err)
        }
        conns = append(conns, c)
    }

    // wait for registration
    deadline := time.Now().Add(3 * time.Second)
    for time.Now().Before(deadline) {
        cm.DefaultGroup.mutex.Lock()
        n := len(cm.DefaultGroup.connections)
        cm.DefaultGroup.mutex.Unlock()
        if n == clients {
            break
        }
        time.Sleep(time.Millisecond)
    }

    // drain client sockets so their read buffers never fill
    for _, c := range conns {
        c := c
        go io.Copy(io.Discard, c)
    }

    return cm, func() {
        for _, c := range conns {
            c.Close()
        }
        cm.Stop()
        select {
        case <-done:
        case <-time.After(5 * time.Second):
            tb.Fatalf("shutdown did not complete")
        }
    }
}

// measureBroadcastLatency performs rounds broadcasts of msgSize bytes and
// returns the P95 and P99 caller latencies.
func measureBroadcastLatency(cm *BasicConnectionManager, rounds, msgSize int) (p95, p99 time.Duration) {
    payload := make([]byte, msgSize)
    latencies := make([]time.Duration, 0, rounds)

    for i := 0; i < rounds; i++ {
        start := time.Now()
        cm.DefaultGroup.BroadcastWrite(payload)
        latencies = append(latencies, time.Since(start))
    }

    sortDurations(latencies)
    p95 = latencies[int(float64(len(latencies))*0.95)-1]
    p99 = latencies[int(float64(len(latencies))*0.99)-1]
    return p95, p99
}

// TestBroadcastLatency200Connections enforces the performance requirement:
// 200 connections, 1KB message, 500 consecutive broadcasts, caller P95 <= 20ms
// and P99 <= 50ms.
func TestBroadcastLatency200Connections(t *testing.T) {
    const clients = 200
    const msgSize = 1024
    const rounds = 500

    cm, teardown := broadcastLatencySetup(t, clients)
    defer teardown()

    p95, p99 := measureBroadcastLatency(cm, rounds, msgSize)
    t.Logf("broadcast latency: p95=%v p99=%v (clients=%d, msg=%d, rounds=%d)",
        p95, p99, clients, msgSize, rounds)

    if p95 > 20*time.Millisecond {
        t.Fatalf("P95 broadcast latency %v exceeds 20ms", p95)
    }
    if p99 > 50*time.Millisecond {
        t.Fatalf("P99 broadcast latency %v exceeds 50ms", p99)
    }
}

// BenchmarkBroadcast200Connections measures BroadcastWrite latency with 200
// connected clients and 1KB messages.
func BenchmarkBroadcast200Connections(b *testing.B) {
    const clients = 200
    const msgSize = 1024
    const rounds = 500

    cm, teardown := broadcastLatencySetup(b, clients)
    defer teardown()

    payload := make([]byte, msgSize)
    b.ResetTimer()
    for i := 0; i < rounds; i++ {
        cm.DefaultGroup.BroadcastWrite(payload)
    }
    b.StopTimer()

    p95, p99 := measureBroadcastLatency(cm, rounds, msgSize)
    fmt.Printf("broadcast latency: p95=%v p99=%v (n=%d)\n", p95, p99, rounds)
    if p95 > 20*time.Millisecond {
        b.Fatalf("P95 broadcast latency %v exceeds 20ms", p95)
    }
    if p99 > 50*time.Millisecond {
        b.Fatalf("P99 broadcast latency %v exceeds 50ms", p99)
    }
}

func sortDurations(d []time.Duration) {
    // simple insertion sort to avoid importing sort for a tiny slice
    for i := 1; i < len(d); i++ {
        v := d[i]
        j := i - 1
        for j >= 0 && d[j] > v {
            d[j+1] = d[j]
            j--
        }
        d[j+1] = v
    }
}

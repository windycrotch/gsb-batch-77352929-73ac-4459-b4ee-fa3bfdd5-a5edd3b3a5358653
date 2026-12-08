// MIT License
//
// Copyright (conn) 2018 dualface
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
    "sync"
    "sync/atomic"
    "time"

    "github.com/dualface/go-gbc/gbc"
)

const (
    connectionPoolSize = 10000

    // connectionQueueSize is the maximum number of broadcast messages queued
    // for a single connection.  When a client cannot keep up, additional
    // broadcasts for that connection are dropped instead of blocking the
    // caller or other connections.
    connectionQueueSize = 1024

    // groupMessageChanSize buffers incoming raw messages so that connection
    // readers are never stuck on an unbuffered channel when the group stopping.
    groupMessageChanSize = 1024

    // defaultWriteTimeout bounds a single write to a client.  A client that
    // cannot accept a write within this window is considered dead and is
    // removed from the group.
    defaultWriteTimeout = time.Second

    // removeWaitTimeout bounds how long Remove waits for the connection
    // writer goroutine to finish its current write.
    removeWaitTimeout = 2 * time.Second

    // groupCloseWaitTimeout bounds how long Close waits for all writer
    // goroutines to exit.  The connection manager enforces the overall
    // 5 seconds shutdown budget around this value.
    groupCloseWaitTimeout = 4 * time.Second
)

type (
    // connectionEntry owns everything that belongs to one connection inside a
    // group: its broadcast queue and the single goroutine that drains it.
    // One writer per connection guarantees that messages written to a
    // connection are serialized and that a slow connection only ever blocks
    // its own writer.
    connectionEntry struct {
        conn gbc.Connection

        queue chan []byte
        stop  chan struct{}
        done  chan struct{}

        stopOnce sync.Once
        closed   int32 // accessed atomically
    }

    connectionsMap = map[gbc.Connection]*connectionEntry

    BasicConnectionGroup struct {
        Name string

        onRawMessageFunc gbc.OnRawMessageFunc
        connections      connectionsMap
        messageChan      chan gbc.RawMessage

        quit     chan struct{}
        quitOnce sync.Once
        loopDone chan struct{}

        running bool
        closed  bool
        mutex   *sync.Mutex
    }

    ConnectionGroupsMap = map[*BasicConnectionGroup]bool

    // writeDeadlineSetter is implemented by connections that can bound a
    // single write.  BasicConnection implements it on top of net.Conn.
    writeDeadlineSetter interface {
        SetWriteDeadline(t time.Time) error
    }
)

func NewBasicConnectionGroup(name string, messageFunc gbc.OnRawMessageFunc) *BasicConnectionGroup {
    g := &BasicConnectionGroup{
        Name:             name,
        onRawMessageFunc: messageFunc,
        connections:      make(connectionsMap, connectionPoolSize),
        messageChan:      make(chan gbc.RawMessage, groupMessageChanSize),
        quit:             make(chan struct{}),
        loopDone:         make(chan struct{}),
        running:          false,
        closed:           false,
        mutex:            &sync.Mutex{},
    }

    return g
}

// interface ConnectionGroup

func (g *BasicConnectionGroup) OnRawMessage(f gbc.OnRawMessageFunc) {
    g.mutex.Lock()
    g.onRawMessageFunc = f
    g.mutex.Unlock()
}

func (g *BasicConnectionGroup) Start() error {
    g.mutex.Lock()
    if g.closed {
        g.mutex.Unlock()
        return fmt.Errorf("connection '%s' group is closed", g.Name)
    }
    if g.running {
        g.mutex.Unlock()
        return fmt.Errorf("connection '%s' group is already running", g.Name)
    }

    g.running = true
    loopDone := g.loopDone
    g.mutex.Unlock()

    go g.loop(loopDone)
    return nil
}

func (g *BasicConnectionGroup) Close() error {
    g.mutex.Lock()
    if g.closed {
        // repeated Close is a no-op, never a panic or a deadlock
        g.mutex.Unlock()
        return nil
    }
    g.closed = true
    running := g.running

    entries := make([]*connectionEntry, 0, len(g.connections))
    for c, e := range g.connections {
        entries = append(entries, e)
        // mark dead and delete under the same lock that BroadcastWrite holds,
        // so no broadcast can enqueue after this point
        atomic.StoreInt32(&e.closed, 1)
        e.stopOnce.Do(func() {
            close(e.stop)
        })
        delete(g.connections, c)
    }
    g.connections = make(connectionsMap)
    g.mutex.Unlock()

    // stop the message loop first: after this point the group accepts no new
    // broadcasts and processes no new incoming messages
    g.quitOnce.Do(func() {
        close(g.quit)
    })

    // detach incoming message channels before closing raw connections
    for _, e := range entries {
        e.conn.SetRawMessageChannel(nil)
    }
    for _, e := range entries {
        e.conn.Close()
    }

    // wait for writers to drain/exit, bounded by the shutdown budget
    deadline := time.Now().Add(groupCloseWaitTimeout)
    for _, e := range entries {
        if !waitChan(e.done, deadline) {
            break
        }
    }
    // then wait for read loops to observe the closed connections and exit,
    // so no per-connection goroutine outlives shutdown
    for _, e := range entries {
        if rd, ok := readerDoneChan(e.conn); ok {
            if !waitChan(rd, deadline) {
                break
            }
        }
    }
    if running {
        waitChan(g.loopDone, deadline)
    }

    return nil
}

func (g *BasicConnectionGroup) Add(c gbc.Connection) error {
    g.mutex.Lock()
    if g.closed {
        g.mutex.Unlock()
        return fmt.Errorf("connection '%s' group is closed", g.Name)
    }
    if _, ok := g.connections[c]; ok {
        g.mutex.Unlock()
        return fmt.Errorf("connection '%p' already exists in group '%p'", &c, g)
    }

    e := &connectionEntry{
        conn:  c,
        queue: make(chan []byte, connectionQueueSize),
        stop:  make(chan struct{}),
        done:  make(chan struct{}),
    }
    g.connections[c] = e
    // attach the channel while holding the group lock: Close marks connections
    // dead and detaches under the same lock, so a connection can never be
    // re-attached to a closing group between these steps
    c.SetRawMessageChannel(g.messageChan)
    g.mutex.Unlock()
    g.watchConnectionClosure(c)

    go g.writeLoop(e)
    return nil
}

func (g *BasicConnectionGroup) Remove(c gbc.Connection) error {
    g.mutex.Lock()
    e, ok := g.connections[c]
    if ok {
        // mark dead while holding the lock BroadcastWrite takes: once Remove
        // returns (and even before it), no new broadcast can be queued here
        atomic.StoreInt32(&e.closed, 1)
        e.stopOnce.Do(func() {
            close(e.stop)
        })
        delete(g.connections, c)
    }
    g.mutex.Unlock()

    if !ok {
        // removing a connection that is already gone is safe and idempotent
        return nil
    }

    // stop receiving further broadcasts for this connection
    c.SetRawMessageChannel(nil)
    g.unwatchConnectionClosure(c)

    // wait (bounded) for the writer to finish the write it may be doing; a
    // message already queued before Remove is allowed to complete, but no
    // broadcast issued after Remove can reach this connection
    waitChan(e.done, time.Now().Add(removeWaitTimeout))
    return nil
}

func (g *BasicConnectionGroup) RawMessageChan() chan gbc.RawMessage {
    return g.messageChan
}

func (g *BasicConnectionGroup) BroadcastWrite(b []byte) {
    // Take a private snapshot of the caller's buffer.  The caller may reuse
    // or mutate b as soon as BroadcastWrite returns, while writers run
    // asynchronously.
    snapshot := make([]byte, len(b))
    copy(snapshot, b)

    g.mutex.Lock()
    for c, e := range g.connections {
        // Only atomic flags and the non-blocking enqueue happen under the lock;
        // never call into a connection here (its Write may take a lock of its
        // own, and a third-party connection could block).

        // A connection that closed itself (player disconnected) must never
        // receive another broadcast.  Check the flag, which the read loop and
        // BasicConnection.Close set before/around detaching.
        if atomic.LoadInt32(&e.closed) != 0 {
            delete(g.connections, c)
            e.stopOnce.Do(func() {
                close(e.stop)
            })
            continue
        }

        // Exactly one enqueue per connection per broadcast.  The per-connection
        // writer serializes writes, so the message is delivered at most once.
        // A full queue means this client is too slow: drop the message for
        // this connection and keep the caller and the other clients moving.
        select {
        case e.queue <- snapshot:
        default:
        }
    }
    g.mutex.Unlock()
}

// private

func (g *BasicConnectionGroup) loop(loopDone chan struct{}) {
    defer func() {
        close(loopDone)
        g.mutex.Lock()
        g.running = false
        g.mutex.Unlock()
    }()

    for {
        select {
        case m := <-g.messageChan:
            g.mutex.Lock()
            f := g.onRawMessageFunc
            g.mutex.Unlock()
            if f != nil {
                f(m)
            }

        case <-g.quit:
            return
        }
    }
}

func (g *BasicConnectionGroup) writeLoop(e *connectionEntry) {
    defer close(e.done)

    for {
        // Prefer stopping over draining a backlog: once the entry is marked
        // dead (Remove/Close/write failure), no new broadcast may reach it, and
        // Remove only needs to wait for the one write that may already be in
        // flight.
        if atomic.LoadInt32(&e.closed) != 0 {
            return
        }
        select {
        case <-e.stop:
            return
        default:
        }

        select {
        case <-e.stop:
            return

        case data := <-e.queue:
            if atomic.LoadInt32(&e.closed) != 0 {
                return
            }

            // Output filters may transform (and in some cases mutate) the
            // bytes they receive, so each connection writes its own copy.
            out := make([]byte, len(data))
            copy(out, data)

            if wd, ok := e.conn.(writeDeadlineSetter); ok {
                wd.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
            }

            if _, err := e.conn.Write(out); err != nil {
                // a write failure removes this connection only; other
                // connections are unaffected.  Close it as well so its read
                // loop cannot leave a stale entry behind.
                atomic.StoreInt32(&e.closed, 1)
                g.detach(e)
                e.conn.SetRawMessageChannel(nil)
                e.conn.Close()
                return
            }
        }
    }
}

// detach removes an entry from the group without waiting for any goroutine.
// It is safe to call multiple times.
func (g *BasicConnectionGroup) detach(e *connectionEntry) bool {
    g.mutex.Lock()
    defer g.mutex.Unlock()

    cur, ok := g.connections[e.conn]
    if !ok || cur != e {
        return false
    }
    delete(g.connections, e.conn)
    return true
}

// watchConnectionClosure registers a callback so a connection that detects
// EOF (player disconnected) is removed from the group promptly instead of
// lingering until the next broadcast.
func (g *BasicConnectionGroup) watchConnectionClosure(c gbc.Connection) {
    setter, ok := c.(interface {
        SetCloseHandler(func())
    })
    if !ok {
        return
    }
    setter.SetCloseHandler(func() {
        g.removeClosedConnection(c)
    })
}

func (g *BasicConnectionGroup) unwatchConnectionClosure(c gbc.Connection) {
    setter, ok := c.(interface {
        SetCloseHandler(func())
    })
    if !ok {
        return
    }
    setter.SetCloseHandler(nil)
}

func (g *BasicConnectionGroup) removeClosedConnection(c gbc.Connection) {
    g.mutex.Lock()
    e, ok := g.connections[c]
    if ok {
        atomic.StoreInt32(&e.closed, 1)
        e.stopOnce.Do(func() {
            close(e.stop)
        })
        delete(g.connections, c)
    }
    g.mutex.Unlock()

    if !ok {
        return
    }

    c.SetRawMessageChannel(nil)
}

func readerDoneChan(c gbc.Connection) (<-chan struct{}, bool) {
    if r, ok := c.(interface {
        ReaderStarted() bool
    }); ok && !r.ReaderStarted() {
        // the read loop was never launched; waiting would block shutdown
        return nil, false
    }
    if r, ok := c.(interface {
        ReaderDone() <-chan struct{}
    }); ok {
        return r.ReaderDone(), true
    }
    return nil, false
}

func waitChan(ch <-chan struct{}, deadline time.Time) bool {
    remaining := time.Until(deadline)
    if remaining <= 0 {
        return false
    }

    timer := time.NewTimer(remaining)
    defer timer.Stop()

    select {
    case <-ch:
        return true
    case <-timer.C:
        return false
    }
}

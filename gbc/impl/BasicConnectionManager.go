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
    "errors"
    "net"
    "strings"
    "sync"
    "time"

    "github.com/dualface/go-cli-colorlog"
    "github.com/dualface/go-gbc/gbc"
)

const (
    // maxShutdownDuration is the hard upper bound for the whole Stop/Start
    // shutdown sequence: stop accepting, then close and evict every group's
    // connections.
    maxShutdownDuration = 5 * time.Second

    // acceptRetryDelay prevents a busy loop if Accept keeps returning an error
    // that is not caused by a closed listener.
    acceptRetryDelay = 10 * time.Millisecond

    // maxAcceptWait bounds how long shutdown waits for the accept goroutine
    // before moving on to closing connections.
    maxAcceptWait = 500 * time.Millisecond
)

type (
    BasicConnectionManager struct {
        DefaultGroup *BasicConnectionGroup

        onConnectFunc gbc.OnConnectFunc
        groups        map[gbc.ConnectionGroup]bool

        mutex     sync.Mutex
        quit      chan struct{}
        quitOnce  sync.Once
        started   bool
        acceptWg  sync.WaitGroup
    }
)

func NewBasicConnectionManager() *BasicConnectionManager {
    cm := &BasicConnectionManager{
        DefaultGroup: NewBasicConnectionGroup("incoming", nil),
        quit:         make(chan struct{}),
        groups:       make(map[gbc.ConnectionGroup]bool),
    }
    return cm
}

// interface ConnectionManager

func (cm *BasicConnectionManager) OnConnect(f gbc.OnConnectFunc) {
    cm.mutex.Lock()
    cm.onConnectFunc = f
    cm.mutex.Unlock()
}

func (cm *BasicConnectionManager) Start(l net.Listener) (err error) {
    clog.PrintInfo("listening at: %s", l.Addr().String())

    cm.mutex.Lock()
    if cm.started {
        cm.mutex.Unlock()
        l.Close()
        return
    }
    cm.started = true
    cm.DefaultGroup.Start()
    cm.acceptWg.Add(1)
    cm.mutex.Unlock()

    go func() {
        defer cm.acceptWg.Done()
        cm.startAcceptConnect(l)
    }()

    // waiting for quit; the quit channel is created in the constructor so a
    // Stop that races with Start (e.g. Ctrl+C during startup) is not lost
    <-cm.quit

    // one overall deadline for the whole shutdown sequence
    deadline := time.Now().Add(maxShutdownDuration)

    // 1. stop accepting new connections
    l.Close()

    // 2. wait for the accept loop to observe the closed listener and exit
    waitGroup(&cm.acceptWg, time.Now().Add(maxAcceptWait))

    // 3. close all groups (this evicts every connection and waits for the
    //    per-connection writer/reader goroutines, all bounded by remaining
    //    shutdown budget)
    cm.mutex.Lock()
    groups := make([]gbc.ConnectionGroup, 0, len(cm.groups)+1)
    for group := range cm.groups {
        groups = append(groups, group)
    }
    groups = append(groups, cm.DefaultGroup)
    cm.groups = make(map[gbc.ConnectionGroup]bool)
    cm.mutex.Unlock()

    for _, group := range groups {
        closeGroupWithin(group, deadline)
    }

    clog.PrintInfo("closed")
    return
}

func (cm *BasicConnectionManager) Stop() {
    // idempotent and safe to call concurrently or before Start
    cm.quitOnce.Do(func() {
        close(cm.quit)
    })
}

// private

func (cm *BasicConnectionManager) startAcceptConnect(l net.Listener) {
    for {
        rawConn, err := l.Accept()
        if err != nil {
            select {
            case <-cm.quit:
                return
            default:
            }

            // Do not spin on a permanently broken listener.  A closed listener
            // reports a net.ErrClosed-style error; detect it explicitly rather
            // than matching error text, and exit immediately.
            if isClosedNetworkError(err) {
                return
            }

            clog.PrintWarn("%s", err.Error())
            time.Sleep(acceptRetryDelay)
            continue
        }

        cm.mutex.Lock()
        onConnectFunc := cm.onConnectFunc
        cm.mutex.Unlock()

        var conn gbc.Connection
        if onConnectFunc == nil {
            conn = NewBasicConnection(rawConn, NewCommandMessageInputFilter())
        } else {
            conn = onConnectFunc(rawConn)
        }

        if err := cm.DefaultGroup.Add(conn); err != nil {
            // group is shutting down: never leak an accepted connection
            conn.Close()
            continue
        }
        conn.Start()
    }
}

func isClosedNetworkError(err error) bool {
    if err == nil {
        return false
    }
    // net.ErrClosed is what a Listener returns after Close on current Go
    // versions; keep the string check for transports that report otherwise.
    if errors.Is(err, net.ErrClosed) {
        return true
    }
    return strings.Contains(err.Error(), "use of closed network connection")
}

func closeGroupWithin(group gbc.ConnectionGroup, deadline time.Time) {
    groupCloseDone := make(chan struct{})
    go func() {
        group.Close()
        close(groupCloseDone)
    }()

    if !waitChan(groupCloseDone, deadline) {
        clog.PrintWarn("connection group did not close within shutdown budget")
    }
}

func waitGroup(wg *sync.WaitGroup, deadline time.Time) bool {
    done := make(chan struct{})
    go func() {
        wg.Wait()
        close(done)
    }()
    return waitChan(done, deadline)
}

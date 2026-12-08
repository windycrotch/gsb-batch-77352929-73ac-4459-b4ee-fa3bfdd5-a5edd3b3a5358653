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
    "errors"
    "sync"
    "sync/atomic"
    "time"

    "github.com/dualface/go-gbc/gbc"
)

var errFakeWrite = errors.New("fake connection write failed")

// fakeConnection is an in-memory gbc.Connection used to exercise the group's
// broadcast concurrency guarantees without real sockets.
type fakeConnection struct {
    id int

    mutex      sync.Mutex
    messages   [][]byte
    discard    bool
    writes     int32
    failWrites bool
    blockChan  chan struct{} // when non-nil, Write blocks until closed or a deadline passes
    closed     int32
    msgChan    chan gbc.RawMessage
    closeHook  func()
    deadline   time.Time
}

func newFakeConnection(id int) *fakeConnection {
    return &fakeConnection{id: id}
}

func (c *fakeConnection) Start() error { return nil }

func (c *fakeConnection) Close() error {
    if atomic.CompareAndSwapInt32(&c.closed, 0, 1) {
        c.mutex.Lock()
        hook := c.closeHook
        c.mutex.Unlock()
        if hook != nil {
            hook()
        }
    }
    return nil
}

func (c *fakeConnection) IsClosed() bool { return atomic.LoadInt32(&c.closed) != 0 }

func (c *fakeConnection) Write(b []byte) (int, error) {
    if c.blockChan != nil {
        select {
        case <-c.blockChan:
        case <-time.After(5 * time.Second):
        }
        return 0, errors.New("fake write blocked")
    }

    atomic.AddInt32(&c.writes, 1)
    if c.failWrites {
        return 0, errFakeWrite
    }

    c.mutex.Lock()
    if !c.discard {
        cp := append([]byte(nil), b...)
        c.messages = append(c.messages, cp)
    }
    c.mutex.Unlock()
    return len(b), nil
}

func (c *fakeConnection) SetRawMessageChannel(mc chan gbc.RawMessage) {
    c.mutex.Lock()
    c.msgChan = mc
    c.mutex.Unlock()
}

func (c *fakeConnection) SetCloseHandler(f func()) {
    c.mutex.Lock()
    c.closeHook = f
    c.mutex.Unlock()
}

func (c *fakeConnection) SetWriteDeadline(t time.Time) error {
    c.mutex.Lock()
    c.deadline = t
    c.mutex.Unlock()
    return nil
}

func (c *fakeConnection) sentMessages() [][]byte {
    c.mutex.Lock()
    defer c.mutex.Unlock()
    out := make([][]byte, len(c.messages))
    copy(out, c.messages)
    return out
}

func (c *fakeConnection) writeCount() int { return int(atomic.LoadInt32(&c.writes)) }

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
    "io"
    "net"
    "sync"
    "sync/atomic"
    "time"

    "github.com/dualface/go-cli-colorlog"
    "github.com/dualface/go-gbc/gbc"
)

const (
    readBufferSize   = 1024 * 4 // 4KB
    readFailureLimit = 3
)

type (
    BasicConnection struct {
        // RawConn and the three fields below are exported for compatibility
        // with existing callers.  Within this type they are only accessed
        // through mutex to keep concurrent Close/Start/Write race-free.
        RawConn      net.Conn
        InputFilter  gbc.InputFilter
        OutputFilter gbc.OutputFilter
        MessageChan  chan gbc.RawMessage

        mutex      sync.RWMutex
        writeMutex sync.Mutex

        closed    int32
        closeOnce sync.Once
        closeErr  error

        closeHandlerMu sync.Mutex
        closeHandler   func()

        readerDone    chan struct{}
        readerOnce    sync.Once
        readerStarted int32
    }
)

func NewBasicConnection(rawConn net.Conn, i gbc.InputFilter) *BasicConnection {
    conn := &BasicConnection{
        RawConn:     rawConn,
        InputFilter: i,
        readerDone:  make(chan struct{}),
    }
    return conn
}

// interface Connection

func (c *BasicConnection) Start() error {
    if c.IsClosed() {
        return net.ErrClosed
    }

    c.mutex.RLock()
    inputFilter := c.InputFilter
    messageChan := c.MessageChan
    c.mutex.RUnlock()

    if inputFilter == nil {
        clog.PrintWarn("connection '%s' not set input filter", c.RawConn.RemoteAddr().String())
    } else {
        inputFilter.SetRawMessageChannel(messageChan)
    }

    if messageChan == nil {
        clog.PrintWarn("connection '%s' not set raw message chan", c.RawConn.RemoteAddr().String())
    }

    atomic.StoreInt32(&c.readerStarted, 1)
    go c.loop()
    return nil
}

func (c *BasicConnection) Close() error {
    c.closeOnce.Do(func() {
        atomic.StoreInt32(&c.closed, 1)

        c.mutex.Lock()
        inputFilter := c.InputFilter
        c.InputFilter = nil
        c.OutputFilter = nil
        c.MessageChan = nil
        c.mutex.Unlock()

        // wake up any sender parked in the input filter before the raw
        // connection goes away
        if inputFilter != nil {
            inputFilter.SetRawMessageChannel(nil)
        }

        c.closeErr = c.RawConn.Close()
    })

    return c.closeErr
}

func (c *BasicConnection) Write(b []byte) (writeLen int, err error) {
    if c.IsClosed() {
        return 0, net.ErrClosed
    }

    // Serialize writes so a deadline and a byte stream are never interleaved
    // by two goroutines writing the same connection.
    c.writeMutex.Lock()
    defer c.writeMutex.Unlock()

    c.mutex.RLock()
    outputFilter := c.OutputFilter
    c.mutex.RUnlock()

    if outputFilter != nil {
        output, err := outputFilter.WriteBytes(b)
        if err != nil {
            return 0, err
        }
        return c.RawConn.Write(output)
    }

    // No output filter configured: write the bytes as-is.  The old
    // implementation dropped them silently, which made every broadcast to an
    // unfiltered connection a no-op.
    return c.RawConn.Write(b)
}

func (c *BasicConnection) SetRawMessageChannel(mc chan gbc.RawMessage) {
    c.mutex.Lock()
    c.MessageChan = mc
    inputFilter := c.InputFilter
    c.mutex.Unlock()

    if inputFilter != nil {
        inputFilter.SetRawMessageChannel(mc)
    }
}

// SetWriteDeadline bounds a single write.  It lets the connection group fail a
// stuck client instead of waiting on it forever.
func (c *BasicConnection) SetWriteDeadline(t time.Time) error {
    return c.RawConn.SetWriteDeadline(t)
}

// IsClosed reports whether Close was initiated.  Implemented so the
// connection group can skip dead connections without attempting a write.
func (c *BasicConnection) IsClosed() bool {
    return atomic.LoadInt32(&c.closed) != 0
}

// SetCloseHandler registers a callback invoked once when the read loop stops
// (EOF or fatal read error).  The group uses it to evict disconnected players
// promptly.  Passing nil clears the handler.
func (c *BasicConnection) SetCloseHandler(f func()) {
    c.closeHandlerMu.Lock()
    c.closeHandler = f
    c.closeHandlerMu.Unlock()
}

// ReaderDone returns a channel closed when the read loop exits.  The group
// uses it to guarantee no read goroutine outlives shutdown.
func (c *BasicConnection) ReaderDone() <-chan struct{} {
    return c.readerDone
}

// ReaderStarted reports whether Start has launched the read loop, so the
// group only waits on readers that actually exist.
func (c *BasicConnection) ReaderStarted() bool {
    return atomic.LoadInt32(&c.readerStarted) != 0
}

// private

func (c *BasicConnection) loop() {
    defer c.readerOnce.Do(func() { close(c.readerDone) })
    defer c.notifyClosed()

    failure := 0
    // use double buffer
    halfBufSize := readBufferSize
    buf := make([]byte, halfBufSize*2, halfBufSize*2)
    offset := 0

    for {
        if atomic.LoadInt32(&c.closed) != 0 {
            break
        }

        if failure >= readFailureLimit {
            // stop read
            break
        }

        avail, err := c.RawConn.Read(buf[offset : offset+halfBufSize])
        if err != nil {
            if c.IsClosed() {
                // closed by us (shutdown or eviction): a read error here is
                // expected and must not be logged as a failure
                break
            }
            if err != io.EOF {
                clog.PrintWarn("reading failed on %s, %s", c.RawConn.RemoteAddr(), err)
                failure++
                continue // try again
            } else if avail == 0 {
                break // conn closed
            }
        } else {
            // reset read failure counter
            failure = 0
        }

        c.mutex.RLock()
        inputFilter := c.InputFilter
        c.mutex.RUnlock()

        if avail > 0 && inputFilter != nil {
            _, err := inputFilter.WriteBytes(buf[offset : offset+avail])
            if err != nil {
                clog.PrintWarn("parsing bytes failed, %s", err)
            }

            offset += avail
        }

        if offset >= halfBufSize {
            offset = 0
        }
    }

    // The peer is gone: release the raw connection and tell the group so the
    // stale entry does not keep receiving broadcasts or cause duplicate
    // delivery after the player reconnects.
    c.Close()
}

func (c *BasicConnection) notifyClosed() {
    c.closeHandlerMu.Lock()
    handler := c.closeHandler
    c.closeHandlerMu.Unlock()

    if handler != nil {
        handler()
    }
}

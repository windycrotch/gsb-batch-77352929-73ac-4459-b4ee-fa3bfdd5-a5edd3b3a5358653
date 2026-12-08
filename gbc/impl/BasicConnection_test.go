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
    "encoding/base64"
    "io"
    "net"
    "testing"
    "time"

    "github.com/dualface/go-gbc/gbc"
)

// encodeForClient reproduces the client-side transform used by the sample
// server: XOR the message bytes then base64-encode them.
func encodeForClient(msg []byte) []byte {
    xored := make([]byte, len(msg))
    for i, b := range msg {
        xored[i] = b ^ 0xff
    }
    out := make([]byte, base64.StdEncoding.EncodedLen(len(xored)))
    base64.StdEncoding.Encode(out, xored)
    return out
}

// TestInputPipelineParsesMessagesAcrossChunkBoundaries verifies the existing
// Base64 -> XOR -> CommandMessage chain still produces the same messages, even
// when the encoded stream arrives in arbitrary pieces.
func TestInputPipelineParsesMessagesAcrossChunkBoundaries(t *testing.T) {
    g := NewBasicConnectionGroup("pipeline", nil)
    received := make(chan gbc.RawMessage, 8)
    g.OnRawMessage(func(m gbc.RawMessage) error {
        received <- m
        return nil
    })
    if err := g.Start(); err != nil {
        t.Fatalf("Start: %v", err)
    }
    defer g.Close()

    clientConn, serverConn := net.Pipe()
    defer clientConn.Close()

    p := NewBasicInputPipeline()
    p.Append(NewBase64DecodeFilter())
    p.Append(NewXORFilter([]byte{0xff}))
    p.Append(NewCommandMessageInputFilter())

    conn := NewBasicConnection(serverConn, p)
    if err := g.Add(conn); err != nil {
        t.Fatalf("Add: %v", err)
    }
    defer conn.Close()
    if err := conn.Start(); err != nil {
        t.Fatalf("Start conn: %v", err)
    }

    payload := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
    msg := NewCommandMessageFromData(7, 9, CommandMessageClangType, payload)
    encoded := encodeForClient(msg.GenBytes())

    // write the encoded stream in uneven chunks to exercise the incremental
    // parsers
    chunk := []byte{3, 5, 1, 7, 2, 11, 4, 6}
    ci := 0
    for off := 0; off < len(encoded); {
        n := int(chunk[ci%len(chunk)])
        if off+n > len(encoded) {
            n = len(encoded) - off
        }
        if _, err := clientConn.Write(encoded[off : off+n]); err != nil {
            t.Fatalf("client write: %v", err)
        }
        off += n
        ci++
    }

    select {
    case raw := <-received:
        m, ok := raw.(*CommandMessage)
        if !ok {
            t.Fatalf("unexpected message type %T", raw)
        }
        if m.MainCmdId() != 7 || m.SubCmdId() != 9 || m.DataType() != CommandMessageClangType {
            t.Fatalf("decoded header mismatch: main=%d sub=%d type=%d",
                m.MainCmdId(), m.SubCmdId(), m.DataType())
        }
        if got := m.DataBytes(); string(got) != string(payload) {
            t.Fatalf("decoded payload = %v, want %v", got, payload)
        }
    case <-time.After(3 * time.Second):
        t.Fatalf("message was not parsed through the filter chain")
    }
}

// TestOutputFilterAppliedOnWrite verifies writes still pass through the output
// filter before hitting the network.
func TestOutputFilterAppliedOnWrite(t *testing.T) {
    clientConn, serverConn := net.Pipe()
    defer clientConn.Close()

    conn := NewBasicConnection(serverConn, nil)
    conn.OutputFilter = NewXORFilter([]byte{0xff})
    defer conn.Close()

    input := []byte{0x10, 0x20, 0x30}
    // XORFilter mutates its input in place, so capture the expected output
    // before the write (this is also why the group gives each connection its
    // own copy of the broadcast bytes).
    want := make([]byte, len(input))
    for i, b := range input {
        want[i] = b ^ 0xff
    }
    got := make([]byte, len(input))

    // net.Pipe is unbuffered, so read concurrently with the write
    readErr := make(chan error, 1)
    go func() {
        clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
        _, err := io.ReadFull(clientConn, got)
        readErr <- err
    }()

    if _, err := conn.Write(input); err != nil {
        t.Fatalf("Write: %v", err)
    }
    if err := <-readErr; err != nil {
        t.Fatalf("read from pipe: %v", err)
    }
    for i := range got {
        if got[i] != want[i] {
            t.Fatalf("output filter not applied: got %v, want %v", got, want)
        }
    }
}

// TestWriteWithoutOutputFilterSendsRawBytes guards against the regression where
// a connection with no output filter silently dropped every write.
func TestWriteWithoutOutputFilterSendsRawBytes(t *testing.T) {
    clientConn, serverConn := net.Pipe()
    defer clientConn.Close()

    conn := NewBasicConnection(serverConn, nil)
    defer conn.Close()

    input := []byte("room-update")
    got := make([]byte, len(input))

    readErr := make(chan error, 1)
    go func() {
        clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
        _, err := io.ReadFull(clientConn, got)
        readErr <- err
    }()

    if _, err := conn.Write(input); err != nil {
        t.Fatalf("Write: %v", err)
    }
    if err := <-readErr; err != nil {
        t.Fatalf("read from pipe: %v", err)
    }
    if string(got) != string(input) {
        t.Fatalf("raw write got %q, want %q", got, input)
    }
}

// TestBasicConnectionCloseIdempotent verifies closing twice is safe and the
// group is told the reader stopped.
func TestBasicConnectionCloseIdempotent(t *testing.T) {
    clientConn, serverConn := net.Pipe()
    defer clientConn.Close()

    conn := NewBasicConnection(serverConn, nil)
    if err := conn.Close(); err != nil {
        t.Fatalf("first Close: %v", err)
    }
    if err := conn.Close(); err != nil {
        t.Fatalf("second Close should be safe: %v", err)
    }
    if !conn.IsClosed() {
        t.Fatalf("connection should report closed")
    }
}

// TestConnectionReaderExitsOnPeerClose verifies a disconnected player's read
// loop terminates and the close handler fires exactly once.
func TestConnectionReaderExitsOnPeerClose(t *testing.T) {
    clientConn, serverConn := net.Pipe()

    conn := NewBasicConnection(serverConn, nil)
    fired := make(chan struct{}, 2)
    conn.SetCloseHandler(func() {
        fired <- struct{}{}
    })
    if err := conn.Start(); err != nil {
        t.Fatalf("Start: %v", err)
    }

    // peer disconnects
    clientConn.Close()

    select {
    case <-fired:
    case <-time.After(2 * time.Second):
        t.Fatalf("close handler was not invoked after peer disconnect")
    }

    select {
    case <-conn.ReaderDone():
    case <-time.After(2 * time.Second):
        t.Fatalf("reader loop did not exit")
    }

    // it must not fire twice
    select {
    case <-fired:
        t.Fatalf("close handler fired more than once")
    case <-time.After(100 * time.Millisecond):
    }
}

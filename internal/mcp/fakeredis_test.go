package mcp

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// fakeRedisServer 是一个本地自造的假 Redis（最小 RESP 协议实现），
// 用于在不依赖真实 Redis 的情况下验收工具行为。
type fakeRedisServer struct {
	ln    net.Listener
	down  atomic.Bool // 置 true 时模拟后端故障：接受连接后立即断开
	mu    sync.Mutex
	store map[string]string
	conns map[net.Conn]struct{}
	cmds  []string // 记录收到过的命令（大写）
}

func newFakeRedisServer() *fakeRedisServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	s := &fakeRedisServer{
		ln:    ln,
		store: make(map[string]string),
		conns: make(map[net.Conn]struct{}),
	}
	go s.serve()
	return s
}

func (s *fakeRedisServer) addr() string { return s.ln.Addr().String() }

// setDown 模拟后端故障：拒绝新连接，并断开所有已建立的连接
// （否则客户端连接池里的空闲连接仍然可用，无法模拟故障）。
func (s *fakeRedisServer) setDown(down bool) {
	s.down.Store(down)
	if down {
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.mu.Unlock()
	}
}

func (s *fakeRedisServer) close() {
	_ = s.ln.Close()
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
}

// receivedCmds 返回收到过的命令序列。
func (s *fakeRedisServer) receivedCmds() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.cmds))
	copy(out, s.cmds)
	return out
}

func (s *fakeRedisServer) serve() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		if s.down.Load() {
			_ = c.Close()
			continue
		}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		go s.handle(c)
	}
}

func (s *fakeRedisServer) handle(c net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		_ = c.Close()
	}()
	r := bufio.NewReader(c)
	for {
		args, err := readRESPArray(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			writeRESPErr(c, "ERR empty command")
			continue
		}
		cmd := strings.ToUpper(args[0])
		s.mu.Lock()
		s.cmds = append(s.cmds, cmd)
		s.mu.Unlock()

		switch cmd {
		case "PING":
			if len(args) > 1 {
				writeRESPBulk(c, args[1])
			} else {
				writeRESPSimple(c, "PONG")
			}
		case "HELLO":
			// go-redis 握手必发 HELLO，必须返回 map（即使 RESP2）
			proto := "2"
			if len(args) > 1 {
				proto = args[1]
			}
			writeRESPHelloMap(c, proto)
		case "CLIENT", "SELECT", "COMMAND", "RESET":
			writeRESPSimple(c, "OK")
		case "SET":
			if len(args) != 3 {
				writeRESPErr(c, "ERR wrong number of arguments for 'set'")
				continue
			}
			s.mu.Lock()
			s.store[args[1]] = args[2]
			s.mu.Unlock()
			writeRESPSimple(c, "OK")
		case "GET":
			if len(args) != 2 {
				writeRESPErr(c, "ERR wrong number of arguments for 'get'")
				continue
			}
			s.mu.Lock()
			v, ok := s.store[args[1]]
			s.mu.Unlock()
			if !ok {
				writeRESPNil(c)
			} else {
				writeRESPBulk(c, v)
			}
		case "DEL":
			s.mu.Lock()
			n := 0
			for _, k := range args[1:] {
				if _, ok := s.store[k]; ok {
					delete(s.store, k)
					n++
				}
			}
			s.mu.Unlock()
			writeRESPInt(c, n)
		case "HGETALL", "KEYS":
			writeRESPEmptyArray(c)
		default:
			writeRESPErr(c, "ERR unknown command '"+cmd+"'")
		}
	}
}

// readRESPArray 读取一个 RESP 数组命令（*N / $len / payload）。
func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := readRESPLine(r)
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		header, err := readRESPLine(r)
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(header, "$") {
			return nil, fmt.Errorf("expected bulk string, got %q", header)
		}
		blen, err := strconv.Atoi(header[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, blen+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:blen]))
	}
	return args, nil
}

func readRESPLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

func writeRESPSimple(c net.Conn, s string) { fmt.Fprintf(c, "+%s\r\n", s) }
func writeRESPErr(c net.Conn, s string)    { fmt.Fprintf(c, "-%s\r\n", s) }
func writeRESPBulk(c net.Conn, s string)   { fmt.Fprintf(c, "$%d\r\n%s\r\n", len(s), s) }
func writeRESPNil(c net.Conn)              { fmt.Fprint(c, "$-1\r\n") }
func writeRESPInt(c net.Conn, n int)       { fmt.Fprintf(c, ":%d\r\n", n) }
func writeRESPEmptyArray(c net.Conn)       { fmt.Fprint(c, "*0\r\n") }

// writeRESPHelloMap 返回 HELLO 握手所需的 map 响应。
func writeRESPHelloMap(c net.Conn, proto string) {
	fmt.Fprintf(c, "%%7\r\n"+
		"$6\r\nserver\r\n$4\r\nfake\r\n"+
		"$7\r\nversion\r\n$5\r\n7.0.0\r\n"+
		"$5\r\nproto\r\n:%s\r\n"+
		"$2\r\nid\r\n:1\r\n"+
		"$4\r\nmode\r\n$10\r\nstandalone\r\n"+
		"$4\r\nrole\r\n$6\r\nmaster\r\n"+
		"$7\r\nmodules\r\n*0\r\n", proto)
}

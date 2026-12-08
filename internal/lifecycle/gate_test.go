package lifecycle

import (
	"sync"
	"testing"
)

func TestGateAcceptsByDefault(t *testing.T) {
	g := NewGate()
	if !g.Accept() {
		t.Fatal("new gate should accept work")
	}
}

func TestGateRejectsAfterShutdown(t *testing.T) {
	g := NewGate()
	g.Shutdown()
	if g.Accept() {
		t.Fatal("gate should reject after Shutdown")
	}
}

func TestGateShutdownIdempotent(t *testing.T) {
	g := NewGate()
	g.Shutdown()
	g.Shutdown()
	if g.Accept() {
		t.Fatal("gate should stay closed after repeated shutdown")
	}
}

func TestGateConcurrentShutdown(t *testing.T) {
	g := NewGate()
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.Shutdown()
		}()
	}
	wg.Wait()
	if g.Accept() {
		t.Fatal("gate should be closed")
	}
}

func TestNilGateAccepts(t *testing.T) {
	var g *Gate
	if !g.Accept() {
		t.Fatal("nil gate should default to accepting")
	}
	g.Shutdown() // must not panic
}

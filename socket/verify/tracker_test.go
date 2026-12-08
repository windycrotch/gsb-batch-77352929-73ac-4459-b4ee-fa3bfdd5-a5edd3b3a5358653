package verify

import (
	"sync"
	"sync/atomic"
)

// fanoutTracker records, per client index and message id, how many times a
// new_message event was delivered. It also counts duplicate deliveries.
type fanoutTracker struct {
	mu        sync.Mutex
	counts    map[int]map[string]int
	duplicate int64
}

func newFanoutTracker() *fanoutTracker {
	return &fanoutTracker{counts: make(map[int]map[string]int)}
}

func (t *fanoutTracker) handler(clientIndex int) func(string, []any) {
	return func(name string, args []any) {
		if name != "new_message" {
			return
		}
		id := envelopeMessageID(messageEnvelope(args))
		if id == "" {
			return
		}
		t.mu.Lock()
		byMsg, ok := t.counts[clientIndex]
		if !ok {
			byMsg = make(map[string]int)
			t.counts[clientIndex] = byMsg
		}
		byMsg[id]++
		if byMsg[id] > 1 {
			atomic.AddInt64(&t.duplicate, 1)
		}
		t.mu.Unlock()
	}
}

func (t *fanoutTracker) count(clientIndex int, messageID string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if byMsg, ok := t.counts[clientIndex]; ok {
		return byMsg[messageID]
	}
	return 0
}

func (t *fanoutTracker) duplicateDeliveries() int64 { return atomic.LoadInt64(&t.duplicate) }

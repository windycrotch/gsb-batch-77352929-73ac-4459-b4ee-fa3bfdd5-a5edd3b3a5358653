package adapter

import "sync"

// defaultDedupCapacity bounds the number of message ids remembered for
// at-most-once room broadcast suppression. At the target load of 1000
// messages/s it covers well over two minutes of retries while keeping the
// map and its FIFO order slice bounded (roughly a few MB).
const defaultDedupCapacity = 200_000

// broadcastDedup is a bounded FIFO set of message ids that have already been
// broadcast to a room. It makes a retried submission with the same
// message_id a no-op at the fan-out layer even if the persistence layer
// returns the already-stored row.
type broadcastDedup struct {
	mu    sync.Mutex
	seen  map[string]struct{}
	order []string
	cap   int
}

func newBroadcastDedup(capacity int) *broadcastDedup {
	if capacity <= 0 {
		capacity = defaultDedupCapacity
	}
	return &broadcastDedup{
		seen: make(map[string]struct{}, capacity/4),
		cap:  capacity,
	}
}

// SeenOrMark reports whether key was already marked. The first caller for a
// key marks it and receives false; every later caller receives true.
func (d *broadcastDedup) SeenOrMark(key string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, ok := d.seen[key]; ok {
		return true
	}

	d.seen[key] = struct{}{}
	d.order = append(d.order, key)

	if len(d.order) > d.cap {
		drop := len(d.order) - d.cap
		for _, old := range d.order[:drop] {
			delete(d.seen, old)
		}
		// Copy to a new backing array so the evicted prefix can be GC'd.
		d.order = append(make([]string, 0, d.cap), d.order[drop:]...)
	}
	return false
}

// Len returns the number of currently remembered ids (diagnostics/tests).
func (d *broadcastDedup) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.seen)
}

package responder

import (
	"container/list"
	"sync"
	"time"
)

// deduper tracks recently-seen webhook delivery IDs so that duplicate
// deliveries (GitHub retries after timeouts or network flaps) only trigger
// the configured actions once per dedup window.
//
// It is bounded in two dimensions:
//   - window: an ID is remembered for this long after first sighting
//   - maxEntries: when full, the oldest entries are evicted (FIFO)
//
// Both bounds keep memory flat regardless of delivery volume. All methods are
// safe for concurrent use.
type deduper struct {
	window     time.Duration
	maxEntries int

	mu    sync.Mutex
	items map[string]*list.Element
	order *list.List // front = newest, back = oldest
}

type dedupEntry struct {
	id        string
	expiresAt time.Time
}

func newDeduper(window time.Duration, maxEntries int) *deduper {
	if window <= 0 {
		window = defaultDedupWindow
	}

	if maxEntries <= 0 {
		maxEntries = defaultDedupMaxEntries
	}

	return &deduper{
		window:     window,
		maxEntries: maxEntries,
		items:      make(map[string]*list.Element, maxEntries),
		order:      list.New(),
	}
}

// check records id and reports whether it is new (true) or a duplicate seen
// within the dedup window (false). Expired entries are treated as new.
func (d *deduper) check(id string) bool {
	now := time.Now()

	d.mu.Lock()
	defer d.mu.Unlock()

	if el, ok := d.items[id]; ok {
		entry := el.Value.(*dedupEntry) //nolint:errcheck // only ever stores *dedupEntry
		if now.Before(entry.expiresAt) {
			dedupDuplicatesTotal.Inc()

			return false
		}

		// expired - drop it and treat this delivery as new
		d.removeLocked(el)
	}

	// entries expire window-after-insert, so expiry order matches list order:
	// evicting expired entries from the back is sufficient
	for back := d.order.Back(); back != nil; back = d.order.Back() {
		entry := back.Value.(*dedupEntry) //nolint:errcheck // only ever stores *dedupEntry
		if now.Before(entry.expiresAt) {
			break
		}

		d.removeLocked(back)
		dedupExpiredTotal.Inc()
	}

	// bound the record count, evicting the oldest first
	for d.order.Len() >= d.maxEntries {
		d.removeLocked(d.order.Back())
		dedupEvictedTotal.Inc()
	}

	el := d.order.PushFront(&dedupEntry{id: id, expiresAt: now.Add(d.window)})
	d.items[id] = el

	dedupRecords.Set(float64(d.order.Len()))

	return true
}

// len reports the number of live records - used by tests and metrics.
func (d *deduper) len() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.order.Len()
}

func (d *deduper) removeLocked(el *list.Element) {
	entry := el.Value.(*dedupEntry) //nolint:errcheck // only ever stores *dedupEntry
	delete(d.items, entry.id)
	d.order.Remove(el)
}

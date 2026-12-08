package responder

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDeduper_DuplicateWithinWindow(t *testing.T) {
	d := newDeduper(time.Hour, 100)

	assert.True(t, d.check("id-1"), "first sighting must be new")
	assert.False(t, d.check("id-1"), "second sighting within window must be a duplicate")
	assert.False(t, d.check("id-1"), "third sighting within window must be a duplicate")
	assert.True(t, d.check("id-2"), "a different ID must be new")
	assert.Equal(t, 2, d.len())
}

func TestDeduper_ExpiresAfterWindow(t *testing.T) {
	d := newDeduper(20*time.Millisecond, 100)

	assert.True(t, d.check("id-1"))
	assert.False(t, d.check("id-1"))

	time.Sleep(30 * time.Millisecond)

	assert.True(t, d.check("id-1"), "ID must be new again after the window elapsed")
	assert.Equal(t, 1, d.len(), "expired entry must be removed")
}

func TestDeduper_EvictsOldestBeyondCapacity(t *testing.T) {
	const max = defaultDedupMaxEntries

	d := newDeduper(time.Hour, max)

	for i := 0; i < max; i++ {
		assert.True(t, d.check(fmt.Sprintf("id-%d", i)))
	}

	assert.Equal(t, max, d.len())

	// one more unique ID must evict the oldest record
	assert.True(t, d.check("id-overflow"))
	assert.Equal(t, max, d.len(), "record count must stay bounded at maxEntries")

	// the oldest ID was evicted, so it is treated as new again...
	assert.True(t, d.check("id-0"), "oldest record must have been evicted")

	// ...while a recent ID is still deduplicated
	assert.False(t, d.check(fmt.Sprintf("id-%d", max-1)))
}

func TestDeduper_ConcurrentSameIDExecutesOnce(t *testing.T) {
	d := newDeduper(time.Hour, 1000)

	const goroutines = 64

	results := make(chan bool, goroutines)

	for i := 0; i < goroutines; i++ {
		go func() { results <- d.check("same-id") }()
	}

	newCount := 0

	for i := 0; i < goroutines; i++ {
		if <-results {
			newCount++
		}
	}

	assert.Equal(t, 1, newCount, "exactly one concurrent delivery of the same ID may be new")
}

package settlement

import "time"

// Config tunes the convergence kernel. The defaults target production values
// from the task budget; tests and the sample override timing to run fast.
type Config struct {
	// Pending is the bounded wait-and-attach buffer configuration.
	Pending PendingConfig

	// DispatcherTick is how often the delivery loop scans due messages.
	DispatcherTick time.Duration
	// DeliveryBatch is the maximum number of due messages claimed per pump.
	DeliveryBatch int
	// AttemptTimeout bounds a single PushOrderStatus call.
	AttemptTimeout time.Duration

	// RetryBase is the initial exponential-backoff delay for transient
	// downstream failures.
	RetryBase time.Duration
	// RetryMax caps the exponential backoff.
	RetryMax time.Duration
	// AttachInterval is the cadence at which not-yet-visible orders are
	// retried while parked in the pending registry.
	AttachInterval time.Duration

	// Clock supplies the current time (defaults to time.Now).
	Clock func() time.Time
}

// DefaultConfig returns the production-oriented configuration.
func DefaultConfig() Config {
	return Config{
		Pending: PendingConfig{
			MaxEntries: 4096,
			TTL:        5 * time.Minute,
		},
		DispatcherTick: 200 * time.Millisecond,
		DeliveryBatch:  128,
		AttemptTimeout: 5 * time.Second,
		RetryBase:      100 * time.Millisecond,
		RetryMax:       2 * time.Second,
		AttachInterval: 500 * time.Millisecond,
		Clock:          time.Now,
	}
}

// Option mutates a Config.
type Option func(*Config)

// WithPendingBounds sets the pending-attach cap and hard TTL.
func WithPendingBounds(maxEntries int, ttl time.Duration) Option {
	return func(c *Config) {
		c.Pending.MaxEntries = maxEntries
		c.Pending.TTL = ttl
	}
}

// WithDispatcherTiming sets the scan tick and the transient retry backoff.
func WithDispatcherTiming(tick, retryBase, retryMax, attachInterval time.Duration) Option {
	return func(c *Config) {
		c.DispatcherTick = tick
		c.RetryBase = retryBase
		c.RetryMax = retryMax
		c.AttachInterval = attachInterval
	}
}

// WithDeliveryBatch sets the per-pump claim limit.
func WithDeliveryBatch(n int) Option {
	return func(c *Config) {
		if n > 0 {
			c.DeliveryBatch = n
		}
	}
}

// WithAttemptTimeout bounds each downstream push.
func WithAttemptTimeout(d time.Duration) Option {
	return func(c *Config) {
		if d > 0 {
			c.AttemptTimeout = d
		}
	}
}

func (c Config) now() time.Time {
	if c.Clock != nil {
		return c.Clock()
	}
	return time.Now()
}

// backoff computes exponential backoff with a cap for the given attempt
// (attempt is the already-incremented attempt count, starting at 1).
func (c Config) backoff(attempt int) time.Duration {
	d := c.RetryBase
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= c.RetryMax {
			return c.RetryMax
		}
	}
	if d > c.RetryMax {
		return c.RetryMax
	}
	return d
}

//go:build !race

package impl

// raceEnabled reports whether the test binary was built with the race
// detector.  Timing assertions are scaled up under -race because instrumentation
// inflates scheduling latency without changing correctness.
const raceEnabled = false

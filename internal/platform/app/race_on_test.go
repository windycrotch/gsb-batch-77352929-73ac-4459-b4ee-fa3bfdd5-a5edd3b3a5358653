//go:build race

package app

// raceEnabled is true when the test binary was built with -race. The race
// detector inflates every request by an order of magnitude, so the acceptance
// harness keeps its correctness assertions but skips the latency budgets in
// that mode — those are measured on a normal local run.
const raceEnabled = true

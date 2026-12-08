//go:build race

package controller_test

// raceDetectorEnabled is true for race-instrumented test binaries (-race). In this mode
// the load acceptance test still validates every logical invariant (cap, single primary
// per group, no duplicate dispatch, full convergence, slot accounting) but skips the
// 90-second wall-clock assertion, since instrumentation slows each reconcile substantially.
const raceDetectorEnabled = true

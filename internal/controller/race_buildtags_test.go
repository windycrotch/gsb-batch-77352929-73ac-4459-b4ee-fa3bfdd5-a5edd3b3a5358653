//go:build !race

package controller_test

// raceDetectorEnabled is false for normal test binaries. The 90-second wall-clock
// convergence assertion in the load acceptance test only runs in this mode; the race
// build performs identical logical work but each round is instrumented and far slower,
// making wall-clock timing an unsuitable correctness signal there.
const raceDetectorEnabled = false

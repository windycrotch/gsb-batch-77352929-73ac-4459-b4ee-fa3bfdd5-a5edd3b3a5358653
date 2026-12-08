//go:build !race

package acceptance

// RaceEnabled is true in builds compiled with the race detector.
const RaceEnabled = false

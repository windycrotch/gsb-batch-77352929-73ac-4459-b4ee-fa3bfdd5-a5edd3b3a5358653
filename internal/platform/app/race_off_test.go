//go:build !race

package app

// raceEnabled is false on a normal build; see race_on_test.go.
const raceEnabled = false

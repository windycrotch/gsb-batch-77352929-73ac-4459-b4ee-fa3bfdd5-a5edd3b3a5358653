package fakesub

import (
	"fmt"
	"math"
	"sort"
)

// GridSpeech builds deterministic fake speech onsets and the SRT of the
// subtitle that belongs to that speech.
//
// Real VAD output is not a perfect periodic grid: dialogue gaps vary and the
// detector reports extra speech segments that do not line up with cue starts.
// A perfectly regular grid would create periodic alias peaks at every grid
// multiple and destroy the matcher's spike shape, so the fake data uses
// irregular cumulative gaps, small onset jitter and a layer of decoy onsets.
// The pairing still produces one dominant offset with sigma far above the
// acceptance gate.
//
// The i-th subtitle cue is timed at cue[i]+fileShift; the matching speech
// onset is cue[i] plus tiny jitter. A positive fileShift means the file is
// late, so the matcher recovers an offset near -fileShift and retimes the
// cues onto the onsets.
func GridSpeech(n int, spacing, start, fileShift float64) (onsets []float64, srt []byte) {
	if n <= 0 {
		n = 80
	}
	if spacing <= 0 {
		spacing = 4
	}
	if start <= 0 {
		start = 2
	}
	rnd := newLCG(int64(n)*7919 + int64(spacing*1000) + int64(start*100) + 0x51ee)

	cues := make([]float64, n)
	t := start
	for i := range cues {
		cues[i] = t
		// irregular gaps around `spacing`, never a fixed period
		t += spacing * (0.55 + 0.9*rndFloat(rnd))
	}

	onsets = make([]float64, 0, 2*n)
	var b []byte
	for i, c := range cues {
		jitter := (rndFloat(rnd) - 0.5) * 0.12 // +/-60ms VAD jitter
		onsets = append(onsets, c+jitter)

		sc := c + fileShift
		end := sc + 1.0 + rndFloat(rnd)*1.2
		b = AppendCue(b, i+1, sc, end, fmt.Sprintf("fake grid cue %03d", i+1))
	}
	// Decoy speech onsets: extra segments the VAD heard that no cue starts
	// at (overlapping talk, noise, an unrelated line). Roughly one per cue.
	horizon := cues[n-1] + spacing
	for i := 0; i < n; i++ {
		onsets = append(onsets, start+rndFloat(rnd)*(horizon-start))
	}
	sort.Float64s(onsets)
	return onsets, b
}

// GridWindows returns a single sampled window covering the whole grid
// timeline, in the [start, length] shape used by subtitles.Request.
func GridWindows(n int, spacing, start float64) [][2]float64 {
	end := start + float64(n)*spacing + 10
	return [][2]float64{{0, end}}
}

// WrongSRT builds a deterministic subtitle whose cue rhythm is unrelated to
// the grid speech: an LCG spreads starts across irregular gaps with a
// different seed, so no offset produces the sharp spike the matcher requires.
func WrongSRT(n int, seed int64) []byte {
	if n <= 0 {
		n = 80
	}
	rnd := newLCG(seed | 1)
	var b []byte
	t := 0.7 + rndFloat(rnd)*0.5
	for i := 0; i < n; i++ {
		dur := 0.9 + rndFloat(rnd)*1.4
		b = AppendCue(b, i+1, t, t+dur, fmt.Sprintf("wrong-rhythm cue %03d", i+1))
		t += 3.4 + rndFloat(rnd)*3.6
	}
	return b
}

// AppendCue appends one SRT cue (index, start/end seconds, text) to b.
func AppendCue(b []byte, index int, start, end float64, text string) []byte {
	return fmt.Appendf(b, "%d\n%s --> %s\n%s\n\n", index, Stamp(start), Stamp(end), text)
}

// Stamp formats seconds as an SRT timestamp HH:MM:SS,mmm.
func Stamp(t float64) string {
	ms := int(math.Max(t, 0)*1000 + 0.5)
	return fmt.Sprintf("%02d:%02d:%02d,%03d",
		ms/3600000, ms/60000%60, ms/1000%60, ms%1000)
}

// lcg is a deterministic linear-congruential generator so fake data is
// identical on every run and platform (no Math.random-style nondeterminism).
type lcg struct{ state uint64 }

func newLCG(seed int64) *lcg { return &lcg{state: uint64(seed) | 1} }

func (r *lcg) next() uint64 {
	r.state = r.state*6364136223846793005 + 1442695040888963407
	return r.state
}

// rndFloat returns a pseudo-random float in [0,1).
func rndFloat(r *lcg) float64 { return float64(r.next()>>33) / float64(1<<31) }

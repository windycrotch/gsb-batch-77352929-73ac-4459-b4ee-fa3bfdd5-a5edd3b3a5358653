//go:build acceptance

package digitalocean

import (
	"sort"
	"time"
)

// percentile returns the p-th percentile (p in [0,100]) of the given
// durations, using linear interpolation between the two nearest order
// statistics (the same method as numpy's default). Interpolation keeps a single
// noisy sample from defining the percentile when the sample count is small.
func percentile(values []time.Duration, p float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(values))
	copy(sorted, values)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	if len(sorted) == 1 {
		return sorted[0]
	}
	rank := float64(len(sorted)-1) * p / 100.0
	lower := int(rank)
	upper := lower + 1
	if upper >= len(sorted) {
		return sorted[len(sorted)-1]
	}
	weight := rank - float64(lower)
	return time.Duration(float64(sorted[lower]) + weight*(float64(sorted[upper])-float64(sorted[lower])))
}

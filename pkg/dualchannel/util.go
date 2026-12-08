package dualchannel

import "sort"

// sortMessagesBySeq sorts messages in place by (ConvID-independent) Seq.
// Callers group by conversation first, so Seq is per-conversation.
func sortMessagesBySeq(ms []Message) {
	sort.SliceStable(ms, func(i, j int) bool { return ms[i].Seq < ms[j].Seq })
}

func sortStrings(s []string) {
	sort.Strings(s)
}

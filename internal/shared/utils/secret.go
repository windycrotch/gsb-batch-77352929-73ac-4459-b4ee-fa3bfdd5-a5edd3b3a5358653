package utils

import "crypto/subtle"

// ConstantTimeEqualString compares two strings without leaking timing
// information about their contents. Strings of different length fail fast
// (the length itself is not treated as secret), while equal-length inputs are
// compared in constant time.
func ConstantTimeEqualString(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	if a == "" {
		return b == ""
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

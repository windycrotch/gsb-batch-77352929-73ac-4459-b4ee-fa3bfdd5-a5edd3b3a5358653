// Package idempotency validates caller-generated request identifiers used for
// retry-safe task submission.
package idempotency

import (
	"errors"
	"strings"
)

// MaxKeyLength bounds the accepted request identifier length. It stays below
// the 128-character limit imposed by the persistence column and the asynq
// TaskID used as a secondary dedup guard.
const MaxKeyLength = 128

var (
	// ErrKeyEmpty is returned when a required request ID is absent or blank.
	ErrKeyEmpty = errors.New("idempotency: request id is empty")
	// ErrKeyTooLong is returned when a request ID exceeds MaxKeyLength.
	ErrKeyTooLong = errors.New("idempotency: request id is too long")
	// ErrKeyInvalid is returned when a request ID contains illegal characters
	// or does not start and end with an alphanumeric character.
	ErrKeyInvalid = errors.New("idempotency: request id has an invalid format")
)

// Normalize trims surrounding whitespace from a request ID.
func Normalize(key string) string {
	return strings.TrimSpace(key)
}

// Validate checks that a request ID is well formed. A valid key:
//   - is between 1 and MaxKeyLength characters after trimming,
//   - contains only ASCII letters, digits, '-', '_', ':' or '.',
//   - starts and ends with an ASCII letter or digit.
//
// The conservative charset keeps the key safe inside Redis keys (asynq
// TaskID), URLs and database columns without additional escaping.
func Validate(key string) error {
	if key == "" {
		return ErrKeyEmpty
	}
	if len(key) > MaxKeyLength {
		return ErrKeyTooLong
	}
	if !isAlphanumeric(key[0]) || !isAlphanumeric(key[len(key)-1]) {
		return ErrKeyInvalid
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if isAlphanumeric(c) || c == '-' || c == '_' || c == ':' || c == '.' {
			continue
		}
		return ErrKeyInvalid
	}
	return nil
}

func isAlphanumeric(c byte) bool {
	return (c >= 'a' && c <= 'z') ||
		(c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9')
}

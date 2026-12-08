package idempotency

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateAccepts(t *testing.T) {
	cases := []string{
		"a",
		"abc123",
		"req-2024-001",
		"req_2024_001",
		"550e8400-e29b-41d4-a716-446655440000",
		"caller.v2:task.abc",
		strings.Repeat("a", MaxKeyLength),
	}
	for _, key := range cases {
		if err := Validate(key); err != nil {
			t.Errorf("Validate(%q) unexpected error: %v", key, err)
		}
	}
}

func TestValidateRejects(t *testing.T) {
	cases := []struct {
		key string
		err error
	}{
		{"", ErrKeyEmpty},
		{strings.Repeat("a", MaxKeyLength+1), ErrKeyTooLong},
		{"-leading-dash", ErrKeyInvalid},
		{"trailing-dash-", ErrKeyInvalid},
		{"has space", ErrKeyInvalid},
		{"bad/slash", ErrKeyInvalid},
		{"emoji-😀", ErrKeyInvalid},
		{"new\nline", ErrKeyInvalid},
	}
	for _, tc := range cases {
		err := Validate(strings.TrimSpace(tc.key))
		if !errors.Is(err, tc.err) {
			t.Errorf("Validate(%q) = %v, want %v", tc.key, err, tc.err)
		}
	}
}

func TestNormalize(t *testing.T) {
	if got := Normalize("  abc  "); got != "abc" {
		t.Errorf("Normalize = %q, want abc", got)
	}
	if got := Normalize("\t\n"); got != "" {
		t.Errorf("Normalize whitespace = %q, want empty", got)
	}
}

func TestValidateAfterNormalize(t *testing.T) {
	if err := Validate(Normalize("  req-1  ")); err != nil {
		t.Fatalf("trimmed key should be valid: %v", err)
	}
}

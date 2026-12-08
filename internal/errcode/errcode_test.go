package errcode

import "testing"

func TestErrorFields(t *testing.T) {
	if InvalidParams.Code() != 1001 {
		t.Fatalf("Code() = %d, want 1001", InvalidParams.Code())
	}
	if InvalidParams.Reason() != "INVALID_PARAMS" {
		t.Fatalf("Reason() = %q, want INVALID_PARAMS", InvalidParams.Reason())
	}
	if InvalidParams.Error() != InvalidParams.Reason() {
		t.Fatalf("Error() = %q, want %q", InvalidParams.Error(), InvalidParams.Reason())
	}
}

func TestIdempotencyAndLifecycleErrorCodes(t *testing.T) {
	cases := []struct {
		err    Error
		code   int
		reason string
	}{
		{IdempotencyKeyInvalid, 2001, "IDEMPOTENCY_KEY_INVALID"},
		{IdempotencyKeyMissing, 2002, "IDEMPOTENCY_KEY_MISSING"},
		{IdempotencyKeyExpired, 2003, "IDEMPOTENCY_KEY_EXPIRED"},
		{TaskNotFound, 2004, "TASK_NOT_FOUND"},
		{ServiceUnavailable, 2005, "SERVICE_UNAVAILABLE"},
	}
	seen := map[int]bool{}
	for _, tc := range cases {
		if tc.err.Code() != tc.code {
			t.Errorf("%s code = %d, want %d", tc.reason, tc.err.Code(), tc.code)
		}
		if tc.err.Reason() != tc.reason {
			t.Errorf("reason = %q, want %q", tc.err.Reason(), tc.reason)
		}
		if seen[tc.code] {
			t.Errorf("duplicate error code %d", tc.code)
		}
		seen[tc.code] = true
	}
}

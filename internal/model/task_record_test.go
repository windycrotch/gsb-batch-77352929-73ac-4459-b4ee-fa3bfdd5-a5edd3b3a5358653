package model

import "testing"

func TestTaskRecordTableName(t *testing.T) {
	if got := (TaskRecord{}).TableName(); got != "task_records" {
		t.Fatalf("TableName() = %q, want task_records", got)
	}
}

func TestIsTerminalState(t *testing.T) {
	cases := []struct {
		state string
		want  bool
	}{
		{TaskStateQueued, false},
		{TaskStateRunning, false},
		{TaskStateSucceeded, true},
		{TaskStateFailed, true},
		{"", false},
		{"unknown", false},
	}
	for _, tc := range cases {
		if got := IsTerminalState(tc.state); got != tc.want {
			t.Errorf("IsTerminalState(%q) = %v, want %v", tc.state, got, tc.want)
		}
	}
}

func TestTaskStatesAreDistinctAndOrdered(t *testing.T) {
	// Guard the literal state strings that are also persisted and compared in
	// conditional SQL updates; an accidental rename would break the state machine.
	want := map[string]string{
		"queued":    TaskStateQueued,
		"running":   TaskStateRunning,
		"succeeded": TaskStateSucceeded,
		"failed":    TaskStateFailed,
	}
	for literal, constValue := range want {
		if literal != constValue {
			t.Errorf("state constant = %q, want literal %q", constValue, literal)
		}
	}
}

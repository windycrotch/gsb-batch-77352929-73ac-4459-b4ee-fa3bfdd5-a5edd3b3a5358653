package ldapsvc

import "testing"

func TestNormalizeFilter(t *testing.T) {
	cases := map[string]string{
		"(uid=%s)":        "(uid=%s)",
		"((member=%s)":    "((member=%s))",
		"(member=%s))":    "((member=%s))",
		"  (member=%s)  ": "(member=%s)",
		"":                "",
		"(a)(b)":          "(a)(b)",
		"((a)(b))":        "((a)(b))",
	}
	for input, want := range cases {
		if got := normalizeFilter(input); got != want {
			t.Errorf("normalizeFilter(%q) = %q, want %q", input, got, want)
		}
	}
}

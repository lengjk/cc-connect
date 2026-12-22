package core

import "testing"

func TestIsBuiltinCommand(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"/new", true},
		{" /new", true},
		{"\t/stop\n", true},
		{"/help 怎么用", true},
		{"/ne", true}, // prefix match, same rule as handleCommand
		{"/foo", false},
		{"hello /new", false},
		{"", false},
		{"/", false},
		{"!ls", false},
	}
	for _, c := range cases {
		if got := IsBuiltinCommand(c.in); got != c.want {
			t.Errorf("IsBuiltinCommand(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

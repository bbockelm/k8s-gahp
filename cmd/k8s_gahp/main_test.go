package main

import "testing"

// A release build's default runner image is the one release-container.yml
// pushes for the same tag (type=ref,event=tag keeps the leading v).
func TestDefaultRunnerImage(t *testing.T) {
	for v, want := range map[string]string{
		"v0.1.0":                  RunnerRepo + ":v0.1.0",
		"v12.3.45":                RunnerRepo + ":v12.3.45",
		"v0.1.0-3-gabc1234":       "",
		"v0.1.0-3-gabc1234-dirty": "",
		"0.1.0":                   "",
		"dev":                     "",
		"abc1234":                 "",
	} {
		if got := defaultRunnerImage(v); got != want {
			t.Errorf("%s: %q, want %q", v, got, want)
		}
	}
}

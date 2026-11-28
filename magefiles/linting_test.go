package main

import "testing"

func TestGolangciLintReinstallCommand(t *testing.T) {
	const tool = "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0"
	tests := []struct {
		name    string
		windows bool
		want    string
	}{
		{"POSIX", false, "GOTOOLCHAIN=go1.27.4 go install " + tool},
		{"Windows", true, `cmd.exe /C "set GOTOOLCHAIN=go1.27.4&& go install ` + tool + `"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := golangciLintReinstallCommand("go1.27.4", "2.14.0", tt.windows); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseGolangciLintVersion(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		release string
		buildGo string
	}{
		{"release", "golangci-lint has version 2.14.0 built with go1.27.3 from abc", "2.14.0", "go1.27"},
		{"development compiler", "golangci-lint has version v2.14.0 built with devel go1.28-test from abc", "2.14.0", "go1.28"},
		{"missing compiler", "golangci-lint has version 2.14.0 from abc", "2.14.0", ""},
		{"unreadable compiler", "golangci-lint has version 2.14.0 built with unknown from abc", "2.14.0", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release, buildGo, err := parseGolangciLintVersion(tt.output)
			if err != nil {
				t.Fatal(err)
			}
			if release.String() != tt.release || buildGo != tt.buildGo {
				t.Fatalf("got release %s and Go %q, want release %s and Go %q", release, buildGo, tt.release, tt.buildGo)
			}
		})
	}
}

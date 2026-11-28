package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGolangciLintCheckCompilerCompatibility(t *testing.T) {
	tests := []struct {
		name        string
		build       string
		wantError   string
		wantWarning bool
	}{
		{"older language version", "go1.26.1", "Armada requires Go language version go1.27", false},
		{"same language version with older patch", "go1.27.1", "", false},
		{"unreadable compiler metadata", "unknown", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := toolchainTestFixture(t, "go1.27.4", "go1.27.2")
			writeToolchainTestFile(t, filepath.Join(dir, "bin", "golangci-lint"),
				"#!/bin/sh\nprintf 'golangci-lint has version 2.14.0 built with %s from fixture\\n' '"+tt.build+"'\n", 0o700)
			warnings, err := os.CreateTemp(dir, "warnings")
			if err != nil {
				t.Fatal(err)
			}
			defer warnings.Close()
			stderr := os.Stderr
			os.Stderr = warnings
			defer func() { os.Stderr = stderr }()

			err = golangciLintCheck()
			if tt.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("expected %q, got %v", tt.wantError, err)
			}
			output, err := os.ReadFile(warnings.Name())
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(string(output), "could not determine the Go version used to build golangci-lint"); got != tt.wantWarning {
				t.Fatalf("unexpected warning output: %q", output)
			}
		})
	}
}

func TestGolangciLintReinstallUsesSelectedCompiler(t *testing.T) {
	tests := []struct {
		name      string
		version   string
		launcher  string
		wantTrace string
	}{
		{"development compiler", "devel go1.28-test fixture", "go1.27.2", "development list go1.28 off\ndevelopment install go1.28 \n"},
		{"bundled custom compiler with plus", "go1.27.4 custom+testing", "go1.27.4 custom+testing", "release list local off\nrelease install local \n"},
		{"named compiler with literal dollar sign", "go1.27.4-custom+$testing", "go1.27.2", "named list local off\nnamed install local \n"},
		{"custom release with spaces", "go1.27.4-custom X:jsonv2", "go1.27.2", "release list go1.27.4-custom X:jsonv2 off\nrelease install go1.27.4-custom X:jsonv2 \n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := toolchainTestFixture(t, tt.version, tt.launcher)
			const pin = golangciLintModule + "@v2.14.1"
			writeToolchainTestFile(t, "tools.yaml", "tools:\n- "+pin+"\n", 0o600)
			t.Setenv("TEST_GO_EXPECTED_INSTALL", pin)
			writeToolchainTestFile(t, filepath.Join(dir, "bin", "golangci-lint"),
				"#!/bin/sh\nprintf 'golangci-lint has version 2.15.0 built with go1.26.1 from fixture\\n'\n", 0o700)
			err := golangciLintCheck()
			if err == nil || !strings.Contains(err.Error(), "`mage reinstallGolangciLint`") {
				t.Fatalf("expected reinstall target for old linter, got %v", err)
			}
			tracePath := filepath.Join(dir, "trace")
			if err := os.Remove(tracePath); err != nil {
				t.Fatal(err)
			}
			if err := ReinstallGolangciLint(); err != nil {
				t.Fatalf("reinstall failed: %v", err)
			}
			trace, err := os.ReadFile(tracePath)
			if err != nil {
				t.Fatal(err)
			}
			if string(trace) != tt.wantTrace {
				t.Fatalf("compiler trace:\n%s\nwant:\n%s", trace, tt.wantTrace)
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

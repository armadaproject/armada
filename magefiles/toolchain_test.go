package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBootstrapToolsCompiler(t *testing.T) {
	tests := []struct {
		name      string
		version   string
		launcher  string
		reject    bool
		wantTrace string
	}{
		{"selected release", "go1.27.4", "go1.27.2", false, "release list go1.27.4 off\nrelease install go1.27.4 \n"},
		{"selected development compiler", "devel go1.28-test fixture", "go1.27.2", false, "development list go1.28 off\ndevelopment install go1.28 \n"},
		{"custom compiler bundled with launcher", "go1.27.4 custom+testing", "go1.27.4 custom+testing", false, "release list local off\nrelease install local \n"},
		{"separately selected custom compiler", "go1.27.4-custom+testing", "go1.27.2", false, "named list local off\nnamed install local \n"},
		{"named compiler with literal dollar sign", "go1.27.4-custom+$testing", "go1.27.2", false, "named list local off\nnamed install local \n"},
		{"release fails module validation", "go1.27.4", "go1.27.2", true, "release list go1.27.4 off\n"},
		{"development compiler fails module validation", "devel go1.28-test fixture", "go1.27.2", true, "development list go1.28 off\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := toolchainTestFixture(t, tt.version, tt.launcher)
			if tt.reject {
				t.Setenv("TEST_GO_REJECT_MODULE", "1")
			}
			err := BootstrapTools()
			if tt.reject {
				if err == nil || !strings.Contains(err.Error(), "loading the Armada Go module") {
					t.Fatalf("expected module validation error, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			trace, err := os.ReadFile(filepath.Join(dir, "trace"))
			if err != nil {
				t.Fatal(err)
			}
			if string(trace) != tt.wantTrace {
				t.Fatalf("compiler trace:\n%s\nwant:\n%s", trace, tt.wantTrace)
			}
		})
	}
}

func toolchainTestFixture(t *testing.T, selectedVersion, launcherVersion string) string {
	t.Helper()
	if onWindows() {
		t.Skip("command fixture requires POSIX sh")
	}
	dir := t.TempDir()
	t.Chdir(dir)
	bin := filepath.Join(dir, "bin")
	goroot := filepath.Join(dir, "selected Go")
	compiler := filepath.Join(goroot, "bin", "fixture_arch", "go")
	for _, path := range []string{bin, filepath.Dir(compiler)} {
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("TEST_GO_VERSION", selectedVersion)
	t.Setenv("TEST_GO_LAUNCHER_VERSION", launcherVersion)
	t.Setenv("TEST_GO_TRACE", filepath.Join(dir, "trace"))
	t.Setenv("TEST_GO_REJECT_MODULE", "")
	t.Setenv("TEST_GO_EXPECTED_INSTALL", "")
	t.Setenv("TEST_GO_BINARY", compiler)
	t.Setenv("TEST_GO_ROOT", goroot)
	if strings.HasPrefix(selectedVersion, "devel ") {
		t.Setenv("TEST_GO_COMPILER", "development")
		t.Setenv("TEST_GO_SELECTOR", "go1.28")
		t.Setenv("GOTOOLCHAIN", "go1.28")
		t.Setenv("GOROOT", filepath.Join(dir, "launcher Go"))
	} else {
		t.Setenv("TEST_GO_COMPILER", "release")
		t.Setenv("TEST_GO_SELECTOR", selectedVersion)
		t.Setenv("GOTOOLCHAIN", "auto")
	}
	t.Setenv("GOWORK", "")
	t.Setenv("GITHUB_ACTIONS", "false")
	t.Setenv("GOBIN", bin)
	t.Setenv("PATH", bin)
	writeToolchainTestFile(t, "tools.yaml", "tools:\n- "+golangciLintModule+"@v2.14.0\n", 0o600)
	writeToolchainTestFile(t, filepath.Join(bin, "go"), `#!/bin/sh
case "$*" in
  'env GOBIN') printf '%s\n' "$GOBIN" ;;
  'env GOVERSION')
    if [ "$GOTOOLCHAIN" = local ]; then
      printf '%s\n' "$TEST_GO_LAUNCHER_VERSION"
    else
      printf '%s\n' "$TEST_GO_VERSION"
    fi
    ;;
  'mod edit -json go.mod') printf '{"Go":"1.27.3"}\n' ;;
  list*|install*)
    case "$GOTOOLCHAIN" in *+*) exit 93 ;; esac
    if [ "$GOTOOLCHAIN" = "$TEST_GO_SELECTOR" ] ||
       { [ "$GOTOOLCHAIN" = local ] && [ "$TEST_GO_VERSION" = "$TEST_GO_LAUNCHER_VERSION" ]; }; then
      GOROOT="$TEST_GO_ROOT"
      export GOROOT
      exec "$TEST_GO_BINARY" "$@"
    fi
    printf 'launcher %s %s %s\n' "$1" "$GOTOOLCHAIN" "$GOWORK" >>"$TEST_GO_TRACE"
    [ "$1" != list ] || [ -z "$TEST_GO_REJECT_MODULE" ]
    ;;
  *) exit 90 ;;
esac
`, 0o700)
	writeToolchainTestFile(t, compiler, `#!/bin/sh
if [ "$TEST_GO_COMPILER" = development ] && [ "$GOROOT" != "$TEST_GO_ROOT" ]; then
  printf 'wrong GOROOT: %s\n' "$GOROOT" >&2
  exit 91
fi
printf '%s %s %s %s\n' "$TEST_GO_COMPILER" "$1" "$GOTOOLCHAIN" "$GOWORK" >>"$TEST_GO_TRACE"
if [ "$1" = list ]; then
  [ "$*" = 'list -m -modfile=go.mod' ] || exit 92
  [ -z "$TEST_GO_REJECT_MODULE" ] || exit 1
fi
if [ "$1" = install ] && [ -n "$TEST_GO_EXPECTED_INSTALL" ]; then
  [ "$2" = "$TEST_GO_EXPECTED_INSTALL" ]
fi
`, 0o700)
	if strings.Contains(selectedVersion, "+") {
		writeToolchainTestFile(t, filepath.Join(bin, selectedVersion), `#!/bin/sh
[ "$GOTOOLCHAIN" = local ] && [ -z "$GOROOT" ] || exit 94
TEST_GO_COMPILER=named exec "$TEST_GO_BINARY" "$@"
`, 0o700)
		t.Setenv("GOROOT", filepath.Join(dir, "launcher Go"))
	}
	return dir
}

func writeToolchainTestFile(t *testing.T, path, contents string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(contents), mode); err != nil {
		t.Fatal(err)
	}
}

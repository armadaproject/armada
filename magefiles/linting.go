package main

import (
	"fmt"
	goversion "go/version"
	"os"
	"strings"

	semver "github.com/Masterminds/semver/v3"
	"github.com/magefile/mage/mg"
	"github.com/magefile/mage/sh"
	"github.com/pkg/errors"
)

const golangciLintModule = "github.com/golangci/golangci-lint/v2/cmd/golangci-lint"

// Extract the golangci-lint version pinned in tools.yaml. The Go lint workflow pins the same version separately.
func golangciLintPinnedVersion() (*semver.Version, error) {
	tools := &ToolsList{}
	if err := readYaml("tools.yaml", tools); err != nil {
		return nil, err
	}
	for _, tool := range tools.Tools {
		if version, found := strings.CutPrefix(tool, golangciLintModule+"@"); found {
			return semver.NewVersion(version)
		}
	}
	return nil, errors.Errorf("%s not found in tools.yaml", golangciLintModule)
}

func parseGolangciLintVersion(output string) (*semver.Version, string, error) {
	fields := strings.Fields(output)
	if len(fields) < 4 {
		return nil, "", errors.Errorf("unexpected version cmd output: %s", output)
	}
	release, err := semver.NewVersion(strings.TrimPrefix(fields[3], "v"))
	if err != nil {
		return nil, "", errors.Wrap(err, "error parsing version")
	}
	_, build, _ := strings.Cut(output, " built with ")
	build, _, _ = strings.Cut(build, " from ")
	for field := range strings.FieldsSeq(build) {
		if lang := goversion.Lang(field); lang != "" {
			return release, lang, nil
		}
	}
	return release, "", nil
}

// Check the native golangci-lint release and its Go language version.
func golangciLintCheck() error {
	pinned, err := golangciLintPinnedVersion()
	if err != nil {
		return errors.Wrap(err, "error getting pinned version")
	}
	output, err := golangcilintOutput("--version")
	if err != nil {
		return golangciLintReinstallError(errors.Wrap(err, "running golangci-lint --version"), pinned)
	}
	release, buildGo, err := parseGolangciLintVersion(output)
	if err != nil {
		return golangciLintReinstallError(err, pinned)
	}
	if err := constraintCheck(release, ">= "+pinned.String(), "golangci-lint"); err != nil {
		return golangciLintReinstallError(err, pinned)
	}
	if buildGo == "" {
		fmt.Fprintln(os.Stderr, "Warning: could not determine the Go version used to build golangci-lint. Continuing with lint.")
		return nil
	}
	requiredGo, err := goModuleLanguageVersion()
	if err != nil {
		return errors.Wrap(err, "reading Go language version for golangci-lint")
	}
	// Match golangci-lint's compatibility check, which compares language versions.
	if goversion.Compare(buildGo, requiredGo) < 0 {
		return golangciLintReinstallError(fmt.Errorf("golangci-lint was built with %s. Armada requires Go language version %s", buildGo, requiredGo), pinned)
	}
	return nil
}

func golangciLintReinstallError(problem error, pinned *semver.Version) error {
	toolchain, err := armadaGoToolchain()
	if err != nil {
		return fmt.Errorf("%s. Could not select Go for reinstall: %w", problem, err)
	}
	command := golangciLintReinstallCommand(toolchain, pinned.String(), onWindows())
	return fmt.Errorf("%s. From the repository root, reinstall it with `%s` and put the install directory first on PATH", problem, command)
}

func golangciLintReinstallCommand(toolchain, release string, windows bool) string {
	install := fmt.Sprintf("go install %s@v%s", golangciLintModule, release)
	if windows {
		return fmt.Sprintf(`cmd.exe /C "set GOTOOLCHAIN=%s&& %s"`, toolchain, install)
	}
	return fmt.Sprintf("GOTOOLCHAIN=%s %s", toolchain, install)
}

// Fixing Linting
func LintFix() error {
	return runGolangciLint("--fix")
}

// Linting Check
func LintCheck() error {
	return runGolangciLint()
}

func runGolangciLint(args ...string) error {
	cmd, err := go_TEST_CMD()
	if err != nil {
		return err
	}
	lintArgs := append([]string{"run"}, args...)
	lintArgs = append(lintArgs, "--timeout", "10m")
	if len(cmd) == 0 {
		mg.Deps(golangciLintCheck)
		output, err := golangcilintOutput(lintArgs...)
		if err != nil {
			fmt.Println(output)
		}
		return err
	}
	cmd = append(cmd, "golangci-lint")
	output, err := dockerOutput(append(cmd, lintArgs...)...)
	fmt.Println(output)
	return err
}

func golangcilintBinary() string {
	return binaryWithExt("golangci-lint")
}

func golangcilintOutput(args ...string) (string, error) {
	return sh.Output(golangcilintBinary(), args...)
}

// func golangcilintRun(args ...string) error {
// 	return sh.Run(golangcilintBinary(), args...)
// }

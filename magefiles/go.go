package main

import (
	"encoding/json"
	"fmt"
	"go/version"
	"os"
	"os/exec"
	"strings"

	semver "github.com/Masterminds/semver/v3"
	"github.com/magefile/mage/sh"
	"github.com/pkg/errors"
)

const GO_VERSION_CONSTRAINT = ">= 1.27.1"

func goBinary() string {
	return binaryWithExt("go")
}

func installDependency(binDir, dependency, version string) error {
	fmt.Println("Installing", dependency+"@"+version, "to", binDir)
	cmd := exec.Command(goBinary(), "install", dependency+"@"+version)
	cmd.Env = append(os.Environ(), "GOBIN="+binDir)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func goOutput(args ...string) (string, error) {
	return sh.Output(goBinary(), args...)
}

func goRun(args ...string) error {
	return sh.Run(goBinary(), args...)
}

func goVersion() (*semver.Version, error) {
	output, err := goOutput("version")
	if err != nil {
		return nil, errors.Errorf("error running version cmd: %v", err)
	}
	fields := strings.Fields(string(output))
	if len(fields) < 3 {
		return nil, errors.Errorf("unexpected version cmd output: %s", output)
	}
	version, err := semver.NewVersion(strings.TrimPrefix(fields[2], "go"))
	if err != nil {
		return nil, errors.Errorf("error parsing version: %v", err)
	}
	return version, nil
}

func goCheck() error {
	version, err := goVersion()
	if err != nil {
		return errors.Errorf("error getting version: %v", err)
	}
	return constraintCheck(version, GO_VERSION_CONSTRAINT, "Go")
}

func goEnv(name string) (string, error) {
	return goOutput("env", name)
}

func goRunWith(env map[string]string, args ...string) error {
	return sh.RunWith(env, goBinary(), args...)
}

func armadaGoToolchain() (string, error) {
	toolchain, err := goEnv("GOVERSION")
	if err != nil {
		return "", fmt.Errorf("selecting the Armada Go toolchain: %w", err)
	}
	if developmentVersion, ok := strings.CutPrefix(toolchain, "devel "); ok {
		// Go names a development toolchain by its language version, e.g. go1.28.
		name, _, _ := strings.Cut(developmentVersion, " ")
		toolchain = version.Lang(name)
		if toolchain == "" {
			return "", fmt.Errorf("cannot identify the selected development Go toolchain from %q", developmentVersion)
		}
	}
	// Validate Armada's go.mod even in a workspace or with a -modfile in GOFLAGS.
	moduleEnv := map[string]string{"GOTOOLCHAIN": toolchain, "GOWORK": "off"}
	if err := goRunWith(moduleEnv, "list", "-m", "-modfile=go.mod"); err != nil {
		return "", fmt.Errorf("loading the Armada Go module: %w", err)
	}
	return toolchain, nil
}

func goModuleLanguageVersion() (string, error) {
	output, err := goOutput("mod", "edit", "-json", "go.mod")
	if err != nil {
		return "", err
	}
	var module struct{ Go string }
	if err := json.Unmarshal([]byte(output), &module); err != nil {
		return "", err
	}
	lang := version.Lang("go" + module.Go)
	if lang == "" {
		return "", fmt.Errorf("invalid Go version %q in go.mod", module.Go)
	}
	return lang, nil
}

func goModuleVersion(name string) (string, error) {
	out, err := goOutput("list", "-m", name)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(out)
	if len(fields) != 2 {
		return "", errors.Errorf("unexpected go list output: %v", fields)
	}
	return fields[1], nil
}

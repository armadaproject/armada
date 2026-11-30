package main

import (
	"fmt"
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
	version, err := goEnv("GOVERSION")
	if err != nil {
		return "", fmt.Errorf("selecting the Armada Go toolchain: %w", err)
	}
	// Pin the exact toolchain. A "+auto" suffix would let an older local Go pass the go.mod check
	// below by switching up, and then build tools outside the module with that older Go.
	toolchain := version
	// Development and GOEXPERIMENT builds report extra words, e.g. "devel go1.28-abc" or
	// "go1.25.3 X:boringcrypto". Neither is a downloadable toolchain name, so keep the
	// GOTOOLCHAIN setting that selected this compiler.
	if strings.Contains(version, " ") {
		if toolchain, err = goEnv("GOTOOLCHAIN"); err != nil {
			return "", fmt.Errorf("selecting the Armada Go toolchain: %w", err)
		}
	}
	// Validate Armada's go.mod even in a workspace or with a -modfile in GOFLAGS.
	moduleEnv := map[string]string{"GOTOOLCHAIN": toolchain, "GOWORK": "off"}
	if err := goRunWith(moduleEnv, "list", "-m", "-modfile=go.mod"); err != nil {
		return "", fmt.Errorf("loading the Armada Go module: %w", err)
	}
	return toolchain, nil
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

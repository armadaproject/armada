package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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

func armadaGoToolchain() (binary string, env map[string]string, err error) {
	env = map[string]string{"GOWORK": "off"}
	root, err := sh.OutputWith(env, goBinary(), "env", "GOROOT")
	if err != nil {
		return "", nil, fmt.Errorf("selecting the Armada Go toolchain: %w", err)
	}
	if root == "" {
		return "", nil, fmt.Errorf("selecting the Armada Go toolchain: GOROOT is empty")
	}
	binary = filepath.Join(root, "bin", goBinary())

	// Use the selected executable directly so Go cannot switch compilers when
	// checking Armada's module outside the workspace or installing a versioned tool.
	env["GOROOT"] = root
	env["GOTOOLCHAIN"] = "local"
	// An explicit -modfile overrides an alternate module file in GOFLAGS.
	if err := sh.RunWith(env, binary, "list", "-m", "-modfile=go.mod"); err != nil {
		return "", nil, fmt.Errorf("loading the Armada Go module: %w", err)
	}
	delete(env, "GOWORK")
	return binary, env, nil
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

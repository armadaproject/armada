package main

import (
	"encoding/json"
	"fmt"
	"go/version"
	"os"
	"os/exec"
	"strings"

	semver "github.com/Masterminds/semver/v3"
	"github.com/magefile/mage/mg"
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

type goToolchain struct {
	command string
	setting string
}

func (toolchain goToolchain) environment() map[string]string {
	env := map[string]string{"GOTOOLCHAIN": toolchain.setting}
	if toolchain.command != "go" {
		// Go clears the launcher's GOROOT when it switches to a named compiler.
		env["GOROOT"] = ""
	}
	return env
}

func (toolchain goToolchain) runWith(env map[string]string, args ...string) error {
	if toolchain.command == "go" {
		return sh.RunWith(env, goBinary(), args...)
	}

	// Mage's sh package expands dollar signs in the executable name.
	cmd := exec.Command(binaryWithExt(toolchain.command), args...)
	cmd.Env = os.Environ()
	for name, value := range env {
		cmd.Env = append(cmd.Env, name+"="+value)
	}
	cmd.Stderr = os.Stderr
	if mg.Verbose() {
		fmt.Fprintln(os.Stderr, "exec:", cmd)
		cmd.Stdout = os.Stdout
	}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("running %s: %w", cmd, err)
	}
	return nil
}

func armadaGoToolchain() (goToolchain, error) {
	selected, err := goEnv("GOVERSION")
	if err != nil {
		return goToolchain{}, fmt.Errorf("selecting the Armada Go toolchain: %w", err)
	}
	toolchain := goToolchain{command: "go", setting: selected}
	if developmentVersion, ok := strings.CutPrefix(selected, "devel "); ok {
		// Go names a development toolchain by its language version, e.g. go1.28.
		name, _, _ := strings.Cut(developmentVersion, " ")
		toolchain.setting = version.Lang(name)
		if toolchain.setting == "" {
			return goToolchain{}, fmt.Errorf("cannot identify the selected development Go toolchain from %q", developmentVersion)
		}
	} else if strings.Contains(selected, "+") {
		// Go interprets '+' in GOTOOLCHAIN as a selection mode separator.
		// Run the selected compiler directly with switching disabled.
		local, err := sh.OutputWith(map[string]string{"GOTOOLCHAIN": "local"}, goBinary(), "env", "GOVERSION")
		if err != nil {
			return goToolchain{}, fmt.Errorf("identifying the launcher's Go toolchain: %w", err)
		}
		toolchain.setting = "local"
		if local != selected {
			toolchain.command = selected
		}
	}
	// Validate Armada's go.mod even in a workspace or with a -modfile in GOFLAGS.
	moduleEnv := toolchain.environment()
	moduleEnv["GOWORK"] = "off"
	if err := toolchain.runWith(moduleEnv, "list", "-m", "-modfile=go.mod"); err != nil {
		return goToolchain{}, fmt.Errorf("loading the Armada Go module: %w", err)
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

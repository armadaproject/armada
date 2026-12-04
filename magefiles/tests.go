package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/magefile/mage/mg"
	"golang.org/x/sync/errgroup"
)

var LocalBin = filepath.Join(os.Getenv("PWD"), "/bin")

var (
	redisImage    = "redis:6.2.6"
	postgresImage = "postgres:14.2"
)

// testPackageParallelism caps how many packages go test runs at once. Many
// tests spin up a fresh Postgres database and apply the full migration chain,
// so running every package in parallel overwhelms the shared test postgres and
// causes context deadline exceeded flakes. 1 runs the whole suite serially,
// which is slow but reliable even on loaded dev machines; raise it on a lighter
// machine to trade some reliability for speed. See Tests.
const testPackageParallelism = "1"

func makeLocalBin() error {
	if _, err := os.Stat(LocalBin); os.IsNotExist(err) {
		err = os.MkdirAll(LocalBin, os.ModePerm)
		if err != nil {
			return err
		}
	}
	return nil
}

const (
	gotestsumModule  = "gotest.tools/gotestsum"
	gotestsumVersion = "v1.13.0"
)

func gotestsumBinary() (string, error) {
	if err := makeLocalBin(); err != nil {
		return "", err
	}
	binDir := filepath.Join(LocalBin, "gotestsum-"+gotestsumVersion)
	binary := filepath.Join(binDir, binaryWithExt("gotestsum"))
	if _, err := os.Stat(binary); os.IsNotExist(err) {
		if err := installDependency(binDir, gotestsumModule, gotestsumVersion); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", err
	}
	return binary, nil
}

// Tests starts Redis and Postgres, runs Go tests and generates coverage reports.
func Tests() (result error) {
	network, err := dockerNet()
	if err != nil {
		return err
	}

	var redisContainer, postgresContainer string
	defer func() {
		for _, container := range []string{redisContainer, postgresContainer} {
			if container == "" {
				continue
			}
			if err := dockerRun("rm", "-f", container); err != nil {
				result = errors.Join(result, fmt.Errorf("remove Go test container %s: %w", container, err))
			}
		}
	}()

	started := time.Now()
	var binary, packages string
	var setup errgroup.Group
	setup.Go(func() error {
		var err error
		redisContainer, err = startGoTestService("redis", redisImage, "redis-cli ping", network,
			"-p", "6379:6379")
		return err
	})
	setup.Go(func() error {
		var err error
		postgresContainer, err = startGoTestService("postgres", postgresImage, "pg_isready -h 127.0.0.1 -U postgres", network,
			"-p", "5432:5432", "-e", "POSTGRES_PASSWORD=psw")
		return err
	})
	setup.Go(func() error {
		var err error
		binary, err = gotestsumBinary()
		return err
	})
	setup.Go(func() error {
		var err error
		packages, err = goOutput("list", "./internal/...")
		return err
	})
	if err := setup.Wait(); err != nil {
		return err
	}
	fmt.Println("Time to prepare Go unit tests:", time.Since(started))

	cmd := []string{
		"--format", "short-verbose",
		"--junitfile", "test-reports/unit-tests.xml",
		"--jsonfile", "test-reports/unit-tests.json",
		"--no-color=false",
		// Cap concurrent package execution so the many Postgres-backed tests
		// (each spins up a fresh database and runs the full migration chain)
		// don't overwhelm the shared test postgres container and blow their
		// context timeouts.
		"--", "-p", testPackageParallelism, "-coverprofile=test-reports/coverage.out",
		"-covermode=atomic", "./cmd/...",
		"./pkg/...",
	}
	cmd = append(cmd, strings.Fields(packages)...)

	testCmd := exec.Command(binary, cmd...)

	// If -verbose was set, we let os.Stdout handles the output.
	// Otherwise, we need to capture the tests output and print it in the case of failures.
	var buffer bytes.Buffer
	if os.Getenv("MAGEFILE_VERBOSE") == "1" {
		testCmd.Stdout = os.Stdout
	} else {
		testCmd.Stdout = &buffer
	}

	if err := testCmd.Run(); err != nil {
		if os.Getenv("MAGEFILE_VERBOSE") == "0" {
			fmt.Println(buffer.String())
		}
		return err
	}

	return nil
}

func startGoTestService(name, image, healthCheck, network string, options ...string) (string, error) {
	args := []string{"create", "--name", name, "--health-cmd", healthCheck,
		"--health-interval", "1s", "--health-timeout", "2s", "--health-retries", "30"}
	if network != "" {
		args = append(args, network)
	}
	args = append(args, options...)
	args = append(args, image)

	// Keep the container ID even when starting fails, so cleanup cannot remove an existing service by name.
	container, err := dockerOutput(args...)
	if err != nil {
		return "", fmt.Errorf("create Go test service %s using %s: %w", name, image, err)
	}
	if err := dockerRun("start", container); err != nil {
		return container, fmt.Errorf("start Go test service %s (%s): %w", name, container, err)
	}
	if err := waitForGoTestService(container); err != nil {
		return container, fmt.Errorf("wait for Go test service %s (%s): %w", name, container, err)
	}
	return container, nil
}

func waitForGoTestService(container string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		output, err := exec.CommandContext(ctx, dockerBinary(), "inspect", "--format",
			"{{.State.Status}} {{.State.Health.Status}}", container).CombinedOutput()
		if err != nil {
			return fmt.Errorf("inspect service health: %w: %s", errors.Join(err, ctx.Err()), strings.TrimSpace(string(output)))
		}
		status := strings.TrimSpace(string(output))
		switch status {
		case "running healthy":
			return nil
		case "running starting":
			select {
			case <-ctx.Done():
				return fmt.Errorf("service health was %q after 30s: %w", status, ctx.Err())
			case <-ticker.C:
			}
		default:
			return fmt.Errorf("service health was %q", status)
		}
	}
}

func runTest(binary, name, outputFileName string) error {
	cmd := exec.Command(binary, "--", "-v", name, "-count=1", "-p", testPackageParallelism)
	file, err := os.Create(filepath.Join("test_reports", outputFileName))
	if err != nil {
		return err
	}
	defer file.Close()
	cmd.Stdout = io.MultiWriter(os.Stdout, file)
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// Teste2eAirflow runs e2e tests for airflow
func Teste2eAirflow() error {
	mg.Deps(AirflowOperator)
	// Waits for Armada to be ready and creates the e2e-test-queue the tests submit to.
	mg.Deps(CheckForArmadaRunning)

	err := dockerRun("run", "-v", "${PWD}/e2e:/e2e", "-v", "${PWD}/third_party/airflow:/code",
		"--workdir", "/code", "-e", "ARMADA_SERVER=server", "-e", "ARMADA_PORT=50051", "--entrypoint",
		"python3", "--network=kind", "armada-airflow-operator-builder:latest",
		"-m", "pytest", "-v", "-s", "/code/test/integration/test_airflow_operator_logic.py")
	if err != nil {
		return err
	}

	return nil
}

// Teste2epython runs e2e tests for python client
func Teste2epython() error {
	mg.Deps(BuildPython)
	mg.Deps(CheckForArmadaRunning)
	args := []string{
		"run",
		"-v", "${PWD}/client/python:/code",
		"--workdir", "/code",
		"-e", "ARMADA_SERVER=server",
		"-e", "ARMADA_PORT=50051",
		"--entrypoint", "python3",
		"--network", "kind",
		"armada-python-client-builder:latest",
		"-m", "pytest",
		"-v", "-s",
		"/code/tests/integration/test_no_auth.py",
	}

	return dockerRun(args...)
}

// TestsNoSetup runs the tests without setup
func TestsNoSetup() error {
	binary, err := gotestsumBinary()
	if err != nil {
		return err
	}

	if err := runTest(binary, "./internal...", "internal.txt"); err != nil {
		return err
	}
	if err := runTest(binary, "./pkg...", "pkg.txt"); err != nil {
		return err
	}
	if err := runTest(binary, "./cmd...", "cmd.txt"); err != nil {
		return err
	}

	return nil
}

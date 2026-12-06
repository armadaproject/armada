package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/magefile/mage/mg"
	"github.com/magefile/mage/sh"
)

var Gotestsum string

var LocalBin = filepath.Join(os.Getenv("PWD"), "/bin")

var (
	redisImage    = "redis:6.2.6"
	postgresImage = "postgres:14.2"
)

// Keep local runs serial unless the caller opts in to parallel packages.
const defaultTestPackageParallelism = "1"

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

// gotestsum ensures that tests use the pinned gotestsum binary.
func gotestsum() error {
	mg.Deps(makeLocalBin)
	binDir := filepath.Join(LocalBin, "gotestsum-"+gotestsumVersion)
	binary := filepath.Join(binDir, binaryWithExt("gotestsum"))
	if _, err := os.Stat(binary); os.IsNotExist(err) {
		if err := installDependency(binDir, gotestsumModule, gotestsumVersion); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	Gotestsum = binary
	return nil
}

// Tests is a mage target that runs the tests and generates coverage reports.
func Tests() error {
	packageParallelism := os.Getenv("ARMADA_TEST_PACKAGE_PARALLELISM")
	if packageParallelism == "" {
		packageParallelism = defaultTestPackageParallelism
	}
	workers, parseErr := strconv.Atoi(packageParallelism)
	if parseErr != nil || workers < 1 {
		return fmt.Errorf("ARMADA_TEST_PACKAGE_PARALLELISM must be a positive integer, got %q", packageParallelism)
	}
	packages, err := unitTestPackages(os.Getenv("ARMADA_TEST_SHARD"))
	if err != nil {
		return err
	}

	mg.Deps(gotestsum)

	docker_Net, err := dockerNet()
	if err != nil {
		return err
	}

	redisArgs := []string{"run", "-d", "--name=redis", "-p=6379:6379"}
	if len(docker_Net) > 0 {
		redisArgs = append(redisArgs, docker_Net)
	}
	redisArgs = append(redisArgs, redisImage)
	err = dockerRun(redisArgs...)
	if err != nil {
		return err
	}

	postgresArgs := []string{"run", "-d", "--name=postgres", "-p", "5432:5432", "-e", "POSTGRES_PASSWORD=psw"}
	if len(docker_Net) > 0 {
		postgresArgs = append(postgresArgs, docker_Net)
	}
	if os.Getenv("ARMADA_TEST_POSTGRES_TMPFS") == "true" {
		postgresArgs = append(postgresArgs, "--tmpfs", "/var/lib/postgresql/data:rw,size=1g")
	}
	postgresArgs = append(postgresArgs, postgresImage)
	err = dockerRun(postgresArgs...)
	if err != nil {
		return err
	}

	defer func() {
		if err := dockerRun("rm", "-f", "redis", "postgres"); err != nil {
			fmt.Println(err)
		}
	}()

	err = sh.Run("sleep", "3")
	if err != nil {
		return err
	}
	cmd := []string{
		"--format", "short-verbose",
		"--junitfile", "test-reports/unit-tests.xml",
		"--jsonfile", "test-reports/unit-tests.json",
		"--no-color=false",
		"--", "-p", packageParallelism, "-coverprofile=test-reports/coverage.out",
		"-covermode=atomic",
	}
	cmd = append(cmd, packages...)

	testCmd := exec.Command(Gotestsum, cmd...)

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

	return err
}

func unitTestPackages(shard string) ([]string, error) {
	if shard == "" {
		internal, err := sh.Output("go", "list", "./internal/...")
		if err != nil {
			return nil, err
		}
		return append([]string{"./cmd/...", "./pkg/..."}, strings.Fields(internal)...), nil
	}

	const shardCount = 4
	shardIndex, err := strconv.Atoi(shard)
	if err != nil || shardIndex < 0 || shardIndex >= shardCount {
		return nil, fmt.Errorf("ARMADA_TEST_SHARD must be between 0 and %d, got %q", shardCount-1, shard)
	}
	listed, err := sh.Output("go", "list", "./cmd/...", "./pkg/...", "./internal/...")
	if err != nil {
		return nil, err
	}

	// Spread the longest database suites across runners. Distribute all other
	// packages in go list order so that new packages are picked up automatically.
	const root = "github.com/armadaproject/armada/"
	slowPackages := map[string]int{
		root + "internal/lookout/repository":          0,
		root + "internal/scheduler":                   1,
		root + "internal/lookoutingester/lookoutdb":   2,
		root + "internal/lookout/pruner":              2,
		root + "internal/scheduler/database":          3,
		root + "internal/scheduleringester":           3,
		root + "internal/eventingester/metrics/redis": 3,
	}
	var packages []string
	var nextShard int
	for _, pkg := range strings.Fields(listed) {
		assigned, slow := slowPackages[pkg]
		if !slow {
			assigned = nextShard
			nextShard = (nextShard + 1) % shardCount
		}
		if assigned == shardIndex {
			packages = append(packages, pkg)
		}
	}
	if len(packages) == 0 {
		return nil, fmt.Errorf("no Go packages assigned to unit-test shard %d", shardIndex)
	}
	return packages, nil
}

func runTest(name, outputFileName string) error {
	cmd := exec.Command(Gotestsum, "--", "-v", name, "-count=1", "-p", defaultTestPackageParallelism)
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
	mg.Deps(gotestsum)

	if err := runTest("./internal...", "internal.txt"); err != nil {
		return err
	}
	if err := runTest("./pkg...", "pkg.txt"); err != nil {
		return err
	}
	if err := runTest("./cmd...", "cmd.txt"); err != nil {
		return err
	}

	return nil
}

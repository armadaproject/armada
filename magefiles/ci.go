package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/magefile/mage/mg"
	"github.com/magefile/mage/sh"
)

func createQueue(armadaCtl, name string) error {
	return runArmadaCtlIgnoreExists(armadaCtl, "create", "queue", name)
}

func prepareIntegrationSuite(armadaCtl string) {
	mg.Deps(CheckSchedulerReady)
	mg.Deps(
		mg.F(verifyArmadaCanSubmit, armadaCtl),
		mg.F(createQueue, armadaCtl, "e2e-basic"),
		mg.F(createQueue, armadaCtl, "e2e-categorization"),
		mg.F(createQueue, armadaCtl, "e2e-preemption"),
		mg.F(createQueue, armadaCtl, "e2e-reprioritization"),
		mg.F(createQueue, armadaCtl, "e2e-node-cancel"),
		mg.F(createQueue, armadaCtl, "e2e-node-preempt"),
	)
}

// createRetryPolicyAndQueue creates the retry policy and the queue that uses
// it. The retry/ testcases submit to this queue. The executor config sets the
// action Delete on the failure categories that this policy retries. The executor thus
// removes the failed pod, and the retry reuses the name of the pod. A retried preemption
// needs no such action, because the scheduler retries it after the pod of the run stops.
func createRetryPolicyAndQueue(armadaCtl string) error {
	policyPath, err := writeRetryPolicyFile()
	if err != nil {
		return fmt.Errorf("failed to stage retry policy file: %w", err)
	}
	defer os.Remove(policyPath)

	out, err := runArmadaCtl(armadaCtl, "create", "retry-policy", "-f", policyPath)
	if err != nil && strings.Contains(out, "already exists") {
		// The policy can remain from an earlier run against a live server.
		// The update makes sure the testcases see the current rules.
		out, err = runArmadaCtl(armadaCtl, "update", "retry-policy", "-f", policyPath)
	}
	if err != nil {
		fmt.Println(out)
		return err
	}

	if err := runArmadaCtlIgnoreExists(armadaCtl, "create", "queue", "e2e-retry-queue", "--retry-policies", "e2e-retry-policy"); err != nil {
		return err
	}

	// The scheduler's queue and policy caches poll on queueRefreshPeriod
	// (3s in the local config) and do not observe creations. Wait one
	// period, so the first testcase always finds the policy in the cache.
	time.Sleep(4 * time.Second)
	return nil
}

func writeRetryPolicyFile() (string, error) {
	const policy = `apiVersion: armadaproject.io/v1beta1
kind: RetryPolicy
name: e2e-retry-policy
retryLimit: 2
defaultAction: Fail
rules:
  - action: Retry
    onCategory: "user_error"
  - action: Retry
    onCategory: "oom"
    mutate:
      resources:
        memory:
          factor: 2.0
  - action: Retry
    onCategory: "preemption"
`
	f, err := os.CreateTemp("", "retry-policy-*.yaml")
	if err != nil {
		return "", err
	}
	defer f.Close()
	if _, err := f.WriteString(policy); err != nil {
		return "", err
	}
	return f.Name(), nil
}

// TestSuite runs the integration tests against an existing full stack.
func TestSuite() error {
	armadaCtl, err := findOrBuildArmadaCtl()
	if err != nil {
		return err
	}
	prepareIntegrationSuite(armadaCtl)
	return runTestSuite(goBinary(), "run", "cmd/testsuite/main.go")
}

const integrationBinDir = "bin/integration"

func buildIntegrationCLIs() error {
	started := time.Now()
	if err := os.MkdirAll(integrationBinDir, 0o755); err != nil {
		return err
	}
	err := goRun("build", "-o", integrationBinDir+string(os.PathSeparator), "./cmd/armadactl", "./cmd/testsuite")
	fmt.Println("Time to build integration CLIs:", time.Since(started))
	return err
}

func integrationCLI(name string) string {
	return filepath.Join(integrationBinDir, binaryWithExt(name))
}

func runTestSuite(binary string, prefix ...string) error {
	// Only set these if they have not already been set
	if os.Getenv("ARMADA_EXECUTOR_INGRESS_URL") == "" {
		os.Setenv("ARMADA_EXECUTOR_INGRESS_URL", "http://localhost")
	}
	if os.Getenv("ARMADA_EXECUTOR_INGRESS_PORT") == "" {
		os.Setenv("ARMADA_EXECUTOR_INGRESS_PORT", "5001")
	}
	timeTakenTestSuite := time.Now()

	suites := []struct {
		label   string
		pattern string
	}{
		{
			label: "regular",
			pattern: "testsuite/testcases/basic/*," +
				"testsuite/testcases/preemption/*," +
				"testsuite/testcases/reprioritization/*," +
				"testsuite/testcases/queue/*",
		},
		// The OOM category assertions require isolated batches.
		{
			label:   "categorization",
			pattern: "testsuite/testcases/categorization/*",
		},
		{
			label:   "retry",
			pattern: "testsuite/testcases/retry/*",
		},
		// The node actions target the same node and queue, so run them separately.
		{
			label:   "node_cancel_by_name_1x5",
			pattern: "testsuite/testcases/node/node_cancel_by_name_1x5.yaml",
		},
		{
			label:   "node_preempt_by_name_1x5",
			pattern: "testsuite/testcases/node/node_preempt_by_name_1x5.yaml",
		},
	}

	for i, suite := range suites {
		timeTaken := time.Now()
		args := slices.Clone(prefix)
		args = append(args, "test",
			"--tests", suite.pattern,
			"--junit", fmt.Sprintf("junit-%s.xml", suite.label),
			"--config", "_local/.armadactl.yaml",
		)
		if err := sh.RunV(binary, args...); err != nil {
			return err
		}
		verb := "Time"
		if i > 0 {
			verb = "Additional time"
		}
		fmt.Printf("(Real) %s to run %s tests: %s\n\n", verb, suite.label, time.Since(timeTaken))
	}

	fmt.Printf("(Real) Total time to run all tests: %s\n\n", time.Since(timeTakenTestSuite))
	return nil
}

// Checks if Armada is ready to accept jobs.
func CheckForArmadaRunning() error {
	mg.Deps(CheckSchedulerReady)
	armadaCtl, err := findOrBuildArmadaCtl()
	if err != nil {
		return err
	}
	return verifyArmadaCanSubmit(armadaCtl)
}

func verifyArmadaCanSubmit(armadaCtl string) error {
	mg.Deps(mg.F(createQueue, armadaCtl, "e2e-test-queue"))
	mg.Deps(mg.F(createRetryPolicyAndQueue, armadaCtl))

	timeout := time.After(2 * time.Minute)
	tick := time.Tick(1 * time.Second)
	seconds := 0
	for {
		select {
		case <-timeout:
			return fmt.Errorf("timed out waiting for Armada to start")
		case <-tick:
			out, _ := runArmadaCtl(armadaCtl, "submit", "./_local/readiness-job.yaml")
			if strings.Contains(out, "Submitted job with id") {
				// Sleep for 1 second to allow Armada to fully start
				time.Sleep(1 * time.Second)
				fmt.Printf("\nArmada took %d seconds to start!\n\n", seconds)
				return nil
			}
			seconds++
		}
	}
}

// CheckSchedulerReady waits until the scheduler reports at least one registered executor.
func CheckSchedulerReady() error {
	return CheckDockerContainerRunning("scheduler", "Retrieved [1-9]+ executors")
}

// CheckDockerContainerRunning repeatedly checks a container's logs until expectedLogRegex matches.
func CheckDockerContainerRunning(containerName string, expectedLogRegex string) error {
	timeout := time.After(1 * time.Minute)
	tick := time.Tick(1 * time.Second)
	seconds := 0

	logMatchRegex, err := regexp.Compile(expectedLogRegex)
	if err != nil {
		return fmt.Errorf("invalid log regex %s - %s", expectedLogRegex, err)
	}

	for {
		select {
		case <-timeout:
			return fmt.Errorf("timed out waiting for %s to start", containerName)
		case <-tick:
			out, err := dockerOutput("compose", "-f", "_local/compose/full.yaml", "logs", containerName)
			if err != nil {
				return err
			}
			if len(logMatchRegex.FindStringSubmatch(out)) > 0 {
				if seconds < 1 {
					fmt.Printf("\n%s had already started!\n\n", containerName)
					return nil
				}
				fmt.Printf("\n%s took %d seconds to start!\n\n", containerName, seconds)
				return nil
			}
			seconds++
		}
	}
}

func runArmadaCtl(armadaCtl string, args ...string) (string, error) {
	armadaCtlArgs := []string{
		"--config", "_local/.armadactl.yaml",
	}
	armadaCtlArgs = append(armadaCtlArgs, args...)
	outBytes, err := exec.Command(armadaCtl, armadaCtlArgs...).CombinedOutput()
	out := string(outBytes)
	return out, err
}

// runArmadaCtlIgnoreExists runs armadactl and accepts an "already exists"
// error. A rerun against a live server thus keeps the resource from the
// earlier run.
func runArmadaCtlIgnoreExists(armadaCtl string, args ...string) error {
	out, err := runArmadaCtl(armadaCtl, args...)
	if err != nil && !strings.Contains(out, "already exists") {
		fmt.Println(out)
		return err
	}

	return nil
}

// Builds armadactl binary using goreleaser and returns the path.
func buildArmadactl() (string, error) {
	err := goreleaserRun("build", "--id", "armadactl", "--single-target", "--snapshot", "--clean")
	if err != nil {
		return "", err
	}

	output, err := sh.Output("sh", "-c", "find dist -name armadactl -type f -print -quit")
	if err != nil {
		return "", err
	}

	return strings.TrimSpace(output), nil
}

// Finds armadactl to submit with, building from source if necessary.
func findOrBuildArmadaCtl() (string, error) {
	// Check dist/ for already-built binary
	if output, err := sh.Output("sh", "-c", "find dist -name armadactl -type f -print -quit 2>/dev/null"); err == nil {
		if path := strings.TrimSpace(output); path != "" {
			return path, nil
		}
	}

	// Check local directory
	if _, err := os.Stat("./armadactl"); err == nil {
		return "./armadactl", nil
	}

	// Check PATH
	if path, err := exec.LookPath("armadactl"); err == nil {
		return path, nil
	}

	// Build from source
	return buildArmadactl()
}

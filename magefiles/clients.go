package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/magefile/mage/mg"
)

// The targets here run the checks of the client libraries that the workflows rust-client, java-client, scala-client,
// dotnet-client and python-client run in CI, with the same commands and versions, so that a change to a client or to
// the protos it is built from can be checked before it is pushed. They run the tools of the machine they are on, as CI
// does, so Rust, a JDK 11 with Maven, the .NET SDK, and tox with the Python versions of client/python/tox.ini have to
// be installed, which the devcontainer image has. The Python client is generated with BuildPython, which uses Docker.

// The versions of Scala that scala-client runs with.
var scalaVersions = []string{"2.12.18", "2.13.15"}

// The versions of Python that python-client runs the tests of, as the environments of tox.
var pythonToxEnvs = []string{"py310", "py312", "py314"}

// TestClients runs the checks of every client library, one after the other, and then says which of them failed.
func TestClients() error {
	mg.Deps(BootstrapProto)

	clients := []struct {
		name string
		run  func() error
	}{
		{"rust", runRustClientChecks},
		{"java", runJavaClientChecks},
		{"scala", runScalaClientChecks},
		{"dotnet", runDotnetClientChecks},
		{"python", runPythonClientChecks},
	}

	type result struct {
		name    string
		err     error
		elapsed time.Duration
	}
	results := make([]result, 0, len(clients))
	for _, c := range clients {
		fmt.Printf("\n=== %s client ===\n", c.name)
		start := time.Now()
		err := c.run()
		results = append(results, result{c.name, err, time.Since(start).Round(time.Second)})
	}

	fmt.Println("\n=== client checks ===")
	var failed []string
	for _, r := range results {
		status := "PASS"
		if r.err != nil {
			status = "FAIL"
			failed = append(failed, r.name)
		}
		fmt.Printf("%s  %-7s %s\n", status, r.name, r.elapsed)
		if r.err != nil {
			fmt.Printf("      %v\n", r.err)
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("the checks of the %s client(s) failed", strings.Join(failed, ", "))
	}
	return nil
}

// TestClientRust runs the checks of the Rust client: formatting, the build, that the generated code is current, the
// tests and clippy, and the build and tests with Rust 1.85, the oldest version that it supports.
func TestClientRust() error {
	mg.Deps(BootstrapProto)
	return runRustClientChecks()
}

// TestClientJava runs the unit tests of the Java client.
func TestClientJava() error {
	mg.Deps(BootstrapProto)
	return runJavaClientChecks()
}

// TestClientScala runs the checks of the Scala client with each of the Scala versions that CI uses: generating the
// sources from the protos, compiling, the tests, and the code style.
func TestClientScala() error {
	mg.Deps(BootstrapProto)
	return runScalaClientChecks()
}

// TestClientDotnet builds the .NET client and runs its tests.
func TestClientDotnet() error {
	mg.Deps(BootstrapProto)
	return runDotnetClientChecks()
}

// TestClientPython generates the Python client, as BuildPython does, and runs its formatting and docs checks and its
// unit tests with each version of Python that CI uses.
func TestClientPython() error {
	mg.Deps(BootstrapProto)
	return runPythonClientChecks()
}

func runRustClientChecks() error {
	const manifest = "client/rust/Cargo.toml"
	if err := requireTools("cargo"); err != nil {
		return err
	}
	steps := [][]string{
		{"cargo", "fmt", "--manifest-path", manifest, "--", "--check"},
		{"cargo", "build", "--manifest-path", manifest},
		{"cargo", "test", "--manifest-path", manifest},
		{"cargo", "clippy", "--manifest-path", manifest, "--all-targets", "--", "-D", "warnings"},
		// The oldest version of Rust that the client supports.
		{"cargo", "+1.85", "build", "--manifest-path", manifest},
		{"cargo", "+1.85", "test", "--manifest-path", manifest},
	}
	for _, step := range steps {
		if err := runCommand("", nil, step...); err != nil {
			return err
		}
	}
	return checkRustGeneratedCode(manifest)
}

// checkRustGeneratedCode regenerates the Rust code of the protos, as the build does with ARMADA_GENERATE, and fails
// when that changes what is there. It compares the files before and after, and not with what is committed, so that
// changes of the files that are not committed yet do not fail it. Files that were out of date stay regenerated, to be
// committed.
func checkRustGeneratedCode(manifest string) error {
	const genDir = "client/rust/src/gen"
	before, err := readFiles(genDir)
	if err != nil {
		return err
	}
	if err := runCommand("", map[string]string{"ARMADA_GENERATE": "1"}, "cargo", "build", "--manifest-path", manifest); err != nil {
		return err
	}
	after, err := readFiles(genDir)
	if err != nil {
		return err
	}
	if changed := changedFiles(before, after); len(changed) > 0 {
		return fmt.Errorf("the generated code of the Rust client was not up to date, and %s was regenerated: commit it", strings.Join(changed, ", "))
	}
	return nil
}

// readFiles reads the files below dir, by their paths relative to it.
func readFiles(dir string) (map[string][]byte, error) {
	files := map[string][]byte{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		files[rel] = content
		return nil
	})
	return files, err
}

// changedFiles lists the files that were added, removed or changed from before to after.
func changedFiles(before, after map[string][]byte) []string {
	var changed []string
	for name, content := range after {
		if old, ok := before[name]; !ok || !bytes.Equal(old, content) {
			changed = append(changed, name)
		}
	}
	for name := range before {
		if _, ok := after[name]; !ok {
			changed = append(changed, name)
		}
	}
	sort.Strings(changed)
	return changed
}

func runJavaClientChecks() error {
	if err := requireTools("mvn"); err != nil {
		return err
	}
	// A clean build, as the README of the client says, so that nothing of an earlier build is used.
	return runCommand("client/java", nil, "mvn", "--batch-mode", "clean", "test")
}

func runScalaClientChecks() (err error) {
	if err := requireTools("mvn"); err != nil {
		return err
	}
	const dir = "client/scala/armada-scala-client"
	// set-scala-version.sh edits the pom.xml. It is put back as it was before, and not from git, so that changes of it
	// that are not committed are kept, whether the checks pass or not.
	pom := filepath.Join(dir, "pom.xml")
	original, err := os.ReadFile(pom)
	if err != nil {
		return err
	}
	info, err := os.Stat(pom)
	if err != nil {
		return err
	}
	defer func() {
		if restoreErr := os.WriteFile(pom, original, info.Mode().Perm()); restoreErr != nil && err == nil {
			err = fmt.Errorf("failed to restore %s: %w", pom, restoreErr)
		}
	}()
	for _, version := range scalaVersions {
		fmt.Printf("--- Scala %s\n", version)
		steps := [][]string{
			{"./set-scala-version.sh", version},
			// A clean build, as CI starts from one for each version: what was compiled with the other version of Scala is
			// not compiled again, and does not run with this one.
			{"mvn", "--batch-mode", "clean", "generate-sources"},
			{"mvn", "--batch-mode", "compile", "-Dspotless.check.skip"},
			{"mvn", "--batch-mode", "test", "-Dspotless.check.skip"},
			{"mvn", "--batch-mode", "spotless:check"},
		}
		for _, step := range steps {
			if err := runCommand(dir, nil, step...); err != nil {
				return fmt.Errorf("with Scala %s: %w", version, err)
			}
		}
	}
	return nil
}

func runDotnetClientChecks() error {
	if err := requireTools("dotnet"); err != nil {
		return err
	}
	const solution = "client/DotNet/Armada.Client.sln"
	if err := runCommand("", nil, "dotnet", "build", solution); err != nil {
		return err
	}
	return runCommand("", nil, "dotnet", "test", solution, "--no-build")
}

func runPythonClientChecks() error {
	if err := requireTools("tox"); err != nil {
		return err
	}
	// The unit tests start mocks of the Armada server and of Binoculars, on the ports of the real ones unless they are
	// given others, and a server of a local stack that is running has the same ports. Free ports of the machine are used.
	ports, err := freePorts(2)
	if err != nil {
		return err
	}
	testEnv := map[string]string{
		"ARMADA_TEST_PORT":            ports[0],
		"ARMADA_TEST_BINOCULARS_PORT": ports[1],
	}
	// The package armada_client is the generated code of the protos, which the tests and the docs need.
	if err := BuildPython(); err != nil {
		return err
	}
	for _, env := range append([]string{"format", "docs-check"}, pythonToxEnvs...) {
		if err := runCommand("client/python", testEnv, "tox", "-e", env); err != nil {
			return err
		}
	}
	return nil
}

// freePorts finds n ports that nothing on the machine is listening on. They are all held until every one is found, so
// that the same port is not found twice.
func freePorts(n int) ([]string, error) {
	var listeners []net.Listener
	defer func() {
		for _, l := range listeners {
			l.Close()
		}
	}()
	ports := make([]string, 0, n)
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", ":0")
		if err != nil {
			return nil, fmt.Errorf("failed to find a free port: %w", err)
		}
		listeners = append(listeners, l)
		ports = append(ports, strconv.Itoa(l.Addr().(*net.TCPAddr).Port))
	}
	return ports, nil
}

// requireTools says what is missing when a tool that a check needs is not installed, and not that a command was not
// found halfway through it.
func requireTools(tools ...string) error {
	var missing []string
	for _, tool := range tools {
		if _, err := exec.LookPath(tool); err != nil {
			missing = append(missing, tool)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("%s not found on the path: the client checks use the tools of the machine they run on, which the devcontainer image has", strings.Join(missing, ", "))
	}
	return nil
}

// runCommand runs a command, in dir when there is one, with env added to the environment, and shows its output.
func runCommand(dir string, env map[string]string, command ...string) error {
	where := ""
	if dir != "" {
		where = "(" + dir + ") "
	}
	fmt.Printf("+ %s%s\n", where, strings.Join(command, " "))
	cmd := exec.Command(command[0], command[1:]...)
	cmd.Dir = dir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = os.Environ()
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w", strings.Join(command, " "), err)
	}
	return nil
}

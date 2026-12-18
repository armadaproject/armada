package main

import (
	"os"

	"github.com/armadaproject/armada/cmd/armadactl/cmd"
	"github.com/armadaproject/armada/internal/armadactl"
	"github.com/armadaproject/armada/internal/common/logging"
)

// Config is handled by cmd/params.go
func main() {
	// Logs go to stderr so they don't end up in machine-readable output (--output json/yaml) on stdout.
	logging.ConfigureCliLoggingTo(os.Stderr)
	root := cmd.RootCmd()
	// Errors can contain text from the server.
	root.SetErr(armadactl.NewEscapingWriter(os.Stderr))
	if err := root.Execute(); err != nil {
		// We don't need to log the error here because cobra has already done this for us
		os.Exit(1)
	}
}

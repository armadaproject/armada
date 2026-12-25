package cmd

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/armadaproject/armada/cmd/armadactl/cmd/utils"
	"github.com/armadaproject/armada/internal/armadactl"
	"github.com/armadaproject/armada/pkg/api"
)

func blockCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "block",
		Short: "Block API operations",
		Long:  "Block API operations. Supported: queue. Existing jobs are unaffected; use cordon to pause scheduling.",
	}
	cmd.AddCommand(blockQueueCmd(armadactl.New()))
	return cmd
}

func unblockCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "unblock",
		Short: "Unblock API operations",
		Long:  "Unblock API operations. Supported: queue",
	}
	cmd.AddCommand(unblockQueueCmd(armadactl.New()))
	return cmd
}

func blockQueueCmd(a *armadactl.App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "queue <queue-name>",
		Short: "Block API operations for a queue",
		Long: `Block API operations for a queue.

By default all operations are blocked. Pass one or more operation flags to block
only those operations. Blocking is additive: existing blocks are kept.`,
		Args: cobra.ExactArgs(1),
		PreRunE: func(cmd *cobra.Command, args []string) error {
			return initParams(cmd, a.Params)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			if err := utils.QueueNameValidation(name); err != nil {
				return fmt.Errorf("provided queue name invalid: %s", err)
			}
			all, operations, err := parseQueueBlockFlags(cmd)
			if err != nil {
				return err
			}
			return a.BlockQueue(name, all, operations)
		},
	}
	addQueueBlockFlags(cmd)
	return cmd
}

func unblockQueueCmd(a *armadactl.App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "queue <queue-name>",
		Short: "Unblock API operations for a queue",
		Long: `Unblock API operations for a queue.

By default all blocks are removed. Pass one or more operation flags to remove
only those blocks.`,
		Args: cobra.ExactArgs(1),
		PreRunE: func(cmd *cobra.Command, args []string) error {
			return initParams(cmd, a.Params)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			if err := utils.QueueNameValidation(name); err != nil {
				return fmt.Errorf("provided queue name invalid: %s", err)
			}
			all, operations, err := parseQueueBlockFlags(cmd)
			if err != nil {
				return err
			}
			return a.UnblockQueue(name, all, operations)
		},
	}
	addQueueBlockFlags(cmd)
	return cmd
}

func addQueueBlockFlags(cmd *cobra.Command) {
	cmd.Flags().Bool("all", false, "Block or unblock all operations. This is the default when no operation flags are set.")
	cmd.Flags().Bool("submit", false, "Block or unblock job submission.")
	cmd.Flags().Bool("cancel", false, "Block or unblock job cancellation.")
	cmd.Flags().Bool("preempt", false, "Block or unblock job preemption.")
	cmd.Flags().Bool("reprioritize", false, "Block or unblock job reprioritization.")
}

func parseQueueBlockFlags(cmd *cobra.Command) (bool, []api.QueueOperation, error) {
	all, err := cmd.Flags().GetBool("all")
	if err != nil {
		return false, nil, fmt.Errorf("error reading all flag: %s", err)
	}
	flags := []struct {
		name      string
		operation api.QueueOperation
	}{
		{"submit", api.QueueOperation_QUEUE_OPERATION_SUBMIT},
		{"cancel", api.QueueOperation_QUEUE_OPERATION_CANCEL},
		{"preempt", api.QueueOperation_QUEUE_OPERATION_PREEMPT},
		{"reprioritize", api.QueueOperation_QUEUE_OPERATION_REPRIORITIZE},
	}
	var operations []api.QueueOperation
	for _, flag := range flags {
		enabled, err := cmd.Flags().GetBool(flag.name)
		if err != nil {
			return false, nil, fmt.Errorf("error reading %s flag: %s", flag.name, err)
		}
		if enabled {
			operations = append(operations, flag.operation)
		}
	}
	if all && len(operations) > 0 {
		return false, nil, fmt.Errorf("--all cannot be combined with operation flags")
	}
	if len(operations) == 0 {
		all = true
	}
	return all, operations, nil
}

package cmd

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/armadactl"
	"github.com/armadaproject/armada/pkg/api"
)

func TestBlockQueueFlags(t *testing.T) {
	tests := map[string]struct {
		flags     []string
		wantAll   bool
		wantOps   []api.QueueOperation
		wantError bool
	}{
		"default blocks all": {
			wantAll: true,
		},
		"explicit all": {
			flags:   []string{"--all"},
			wantAll: true,
		},
		"single operation": {
			flags:   []string{"--submit"},
			wantOps: []api.QueueOperation{api.QueueOperation_QUEUE_OPERATION_SUBMIT},
		},
		"multiple operations": {
			flags:   []string{"--submit", "--cancel", "--preempt", "--reprioritize"},
			wantOps: []api.QueueOperation{
				api.QueueOperation_QUEUE_OPERATION_SUBMIT,
				api.QueueOperation_QUEUE_OPERATION_CANCEL,
				api.QueueOperation_QUEUE_OPERATION_PREEMPT,
				api.QueueOperation_QUEUE_OPERATION_REPRIORITIZE,
			},
		},
		"all cannot be combined with operations": {
			flags:     []string{"--all", "--submit"},
			wantError: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			a := armadactl.New()
			cmd := blockQueueCmd(a)
			var gotAll bool
			var gotOps []api.QueueOperation
			cmd.PreRunE = func(*cobra.Command, []string) error {
				a.Params.QueueAPI.Block = func(_ string, all bool, ops []api.QueueOperation) error {
					gotAll = all
					gotOps = ops
					return nil
				}
				return nil
			}
			cmd.SetArgs(append([]string{"q1"}, tc.flags...))

			err := cmd.Execute()
			if tc.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantAll, gotAll)
			require.Equal(t, tc.wantOps, gotOps)
		})
	}
}

func TestUnblockQueueDefaultClearsAll(t *testing.T) {
	a := armadactl.New()
	cmd := unblockQueueCmd(a)
	cmd.PreRunE = func(*cobra.Command, []string) error {
		a.Params.QueueAPI.Unblock = func(_ string, all bool, ops []api.QueueOperation) error {
			require.True(t, all)
			require.Empty(t, ops)
			return nil
		}
		return nil
	}
	cmd.SetArgs([]string{"q1"})
	require.NoError(t, cmd.Execute())
}

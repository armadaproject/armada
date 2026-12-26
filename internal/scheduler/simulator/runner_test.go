package simulator

import (
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
)

func TestWorkloadSpecFromFilePath_Testdata(t *testing.T) {
	var paths []string
	err := filepath.WalkDir("testdata/workloads", func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && filepath.Ext(path) == ".yaml" {
			paths = append(paths, path)
		}
		return err
	})
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			_, err := WorkloadSpecFromFilePath(path)
			require.NoError(t, err)
		})
	}
}

func TestWorkloadSpecFromFilePath_Durations(t *testing.T) {
	workloadSpec, err := WorkloadSpecFromFilePath("testdata/workloads/small-long_big-long/only-big.yaml")
	require.NoError(t, err)
	jobTemplate := workloadSpec.Queues[0].JobTemplates[0]
	assert.Equal(t, 30*time.Minute, protoutil.ToStdDuration(jobTemplate.EarliestSubmitTime))
	assert.Equal(t, 60*time.Minute, protoutil.ToStdDuration(jobTemplate.RuntimeDistribution.Minimum))
	assert.Equal(t, 6*time.Minute, protoutil.ToStdDuration(jobTemplate.RuntimeDistribution.TailMean))
}

func TestClusterSpecFromFilePath_Testdata(t *testing.T) {
	paths, err := filepath.Glob("testdata/clusters/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			_, err := ClusterSpecFromFilePath(path)
			require.NoError(t, err)
		})
	}
}

package executorstate

import (
	"fmt"
	"strings"
	"time"
)

type ExecutorUnhealthyReason string

const (
	// ExecutorStale is an executor that has not been in contact within the executor timeout.
	ExecutorStale ExecutorUnhealthyReason = "stale"
	// ExecutorLagging is an executor with more unacknowledged jobs than the configured limit.
	ExecutorLagging ExecutorUnhealthyReason = "lagging"
	// ExecutorCordoned is a cordoned executor.
	ExecutorCordoned ExecutorUnhealthyReason = "cordoned"
)

type ExecutorProblem struct {
	Reason ExecutorUnhealthyReason
	Detail string
}

type ExecutorHealth struct {
	ExecutorId string
	Problems   []ExecutorProblem
}

func (h ExecutorHealth) IsHealthy() bool {
	return len(h.Problems) == 0
}

func (h ExecutorHealth) String() string {
	if h.IsHealthy() {
		return fmt.Sprintf("%s: healthy", h.ExecutorId)
	}
	problems := make([]string, 0, len(h.Problems))
	for _, problem := range h.Problems {
		problems = append(problems, fmt.Sprintf("%s (%s)", problem.Reason, problem.Detail))
	}
	return fmt.Sprintf("%s: %s", h.ExecutorId, strings.Join(problems, ", "))
}

type ExecutorHealthConfig struct {
	// An executor that has not sent a lease request for longer than this is stale.
	ExecutorTimeout time.Duration
	// An executor with more unacknowledged jobs than this is lagging.
	MaxUnacknowledgedJobsPerExecutor uint
}

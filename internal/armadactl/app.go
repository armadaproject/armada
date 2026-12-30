/*
Package armadactl contains all the business logic for armadactl.
It has no dependency on either viper or cobra libraries, and can be unit tested.

Output writer for the App is configurable so that tests can easily capture
and perform assertions on it. Params are initialised in the param package,
so that this package can be clear of viper dependency.

# TODO there should be a type that uniquely represents a job, instead of having to pass around several parameters

TODO add methods for querying more detailed info about queues and jobs (current priority and so on)
*/
package armadactl

import (
	"crypto/rand"
	"io"
	"os"

	"github.com/armadaproject/armada/pkg/client"
	"github.com/armadaproject/armada/pkg/client/executor"
	"github.com/armadaproject/armada/pkg/client/job"
	"github.com/armadaproject/armada/pkg/client/node"
	"github.com/armadaproject/armada/pkg/client/queue"
	"github.com/armadaproject/armada/pkg/client/retrypolicy"
)

type App struct {
	// Parameters passed to the CLI by the user.
	Params *Params
	// Out is used to write the output. Default to standard out,
	// but can be overridden in tests to make assertions on the applications's output.
	Out io.Writer
	// Source of randomness. Tests can use a mocked random source in order to provide
	// deterministic testing behaviour.
	Random io.Reader
}

// Params struct holds all user-customizable parameters.
// Using a single struct for all CLI commands ensures that all flags are distinct
// and that they can be provided either dynamically on a command line, or
// statically in a config file that's reused between command runs.
type Params struct {
	ApiConnectionDetails *client.ApiConnectionDetails
	// Output selects the output format. The zero value is the default human-oriented text.
	Output         OutputFormat
	QueueAPI       *QueueAPI
	RetryPolicyAPI *RetryPolicyAPI
	ExecutorAPI    *ExecutorAPI
	NodeAPI        *NodeAPI
	JobAPI         *JobAPI
}

// JobAPI holds the functions that read jobs, which call the Jobs API of the Armada server, and are replaceable for
// testing, like those of the other APIs.
type JobAPI struct {
	Get  job.GetAPI
	List job.ListAPI
}

// QueueAPI struct holds pointers to functions that are called by armadactl.
// The function types are defined in in /pkg/client/queue.
// By default, they point to functions defined in /pkg/client/queue, which call the Armada server gRPC API.
// However, they are user-replaceable to facilitate testing.
// TODO Consider replacing with an interface
type QueueAPI struct {
	Create   queue.CreateAPI
	Delete   queue.DeleteAPI
	Get      queue.GetAPI
	GetAll   queue.GetAllAPI
	Update   queue.UpdateAPI
	Cordon   queue.CordonAPI
	Uncordon queue.UncordonAPI
	Cancel   queue.CancelAPI
	Preempt  queue.PreemptAPI
}

type ExecutorAPI struct {
	Cordon            executor.CordonAPI
	Uncordon          executor.UncordonAPI
	CancelOnExecutor  executor.CancelAPI
	PreemptOnExecutor executor.PreemptAPI
	Delete            executor.DeleteAPI
}

type RetryPolicyAPI struct {
	Create retrypolicy.CreateAPI
	Delete retrypolicy.DeleteAPI
	Get    retrypolicy.GetAPI
	GetAll retrypolicy.GetAllAPI
	Update retrypolicy.UpdateAPI
}

type NodeAPI struct {
	PreemptOnNode node.PreemptAPI
	CancelOnNode  node.CancelAPI
}

// New instantiates an App with default parameters, including standard output
// and cryptographically secure random source.
func New() *App {
	return &App{
		Params: &Params{
			QueueAPI:       &QueueAPI{},
			RetryPolicyAPI: &RetryPolicyAPI{},
			ExecutorAPI:    &ExecutorAPI{},
			NodeAPI:        &NodeAPI{},
			JobAPI:         &JobAPI{},
		},
		Out:    os.Stdout,
		Random: rand.Reader,
	}
}

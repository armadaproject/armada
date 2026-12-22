package job

import (
	"context"
	"fmt"
	"time"

	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
)

// requestTimeout is how long a command may take to get its answer from the server, which includes waiting for the
// connection. It is longer than the time the server gives a listing of jobs, so that when the server runs out of
// that, it is the one to say so.
const requestTimeout = time.Minute

// withJobsClient calls f with a client of the Jobs API of the server of the connection, and the time that f has.
func withJobsClient[T any](
	getConnectionDetails client.ConnectionDetails,
	f func(ctx context.Context, jobs api.JobsClient) (T, error),
) (T, error) {
	var zero T
	connectionDetails, err := getConnectionDetails()
	if err != nil {
		return zero, fmt.Errorf("failed to obtain api connection details: %s", err)
	}
	conn, err := client.CreateApiConnection(connectionDetails)
	if err != nil {
		return zero, fmt.Errorf("failed to connect to api because %s", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	return f(ctx, api.NewJobsClient(conn))
}

// explain is the error of a failed call to the server as it is told to the user, which says what they can do about
// it where there is something.
func explain(err error, request string) error {
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("%s request failed: %s", request, err)
	}
	switch st.Code() {
	case codes.InvalidArgument:
		// The message is the server's own, written for the person who made the request.
		return errors.New(st.Message())
	case codes.NotFound:
		// The command says which job it asked for, so the error does not need to.
		return errors.New("not found")
	case codes.Unimplemented:
		return errors.New("this Armada server cannot do that: it is older than this armadactl, and needs to be upgraded")
	case codes.DeadlineExceeded:
		return fmt.Errorf("%s request timed out: %s", request, st.Message())
	}
	return fmt.Errorf("%s request failed: %s", request, st.Message())
}

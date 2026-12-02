package armadactl

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client/domain"
)

func TestEscapeControlChars(t *testing.T) {
	for name, tc := range map[string]struct{ in, want string }{
		"plain text":             {"exit code 1", "exit code 1"},
		"newline and tab":        {"a\n\tb", "a\n\tb"},
		"printable unicode":      {"héllo 日本 \ufffd", "héllo 日本 \ufffd"},
		"ESC":                    {"\x1b[2Jx", `\x1b[2Jx`},
		"BEL":                    {"\x1b]0;title\a", `\x1b]0;title\x07`},
		"carriage return":        {"real\rfake", `real\x0dfake`},
		"DEL":                    {"a\x7f", `a\x7f`},
		"C1 control character":   {"\u009b2J", `\x9b2J`},
		"byte that is not UTF-8": {"\x9b2J", `\x9b2J`},
		"truncated UTF-8 at end": {"a\xe6\x97", `a\xe6\x97`},
		"empty":                  {"", ""},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, escapeControlChars(tc.in))
		})
	}
}

func TestEscapingWriter(t *testing.T) {
	buf := new(bytes.Buffer)
	n, err := NewEscapingWriter(buf).Write([]byte("Error: \x1b[31mbad\n"))
	require.NoError(t, err)
	assert.Equal(t, len("Error: \x1b[31mbad\n"), n)
	assert.Equal(t, `Error: \x1b[31mbad`+"\n", buf.String())
}

func TestPrintSummaryEscapesRequestor(t *testing.T) {
	buf := new(bytes.Buffer)
	app := &App{Out: buf}
	app.printSummary(domain.NewWatchContext(), &api.JobPreemptingEvent{
		JobId:     "job-1",
		Created:   protoutil.ToTimestamp(time.Unix(0, 0)),
		Requestor: "alice\x1b[2J",
	})
	assert.Contains(t, buf.String(), `user: alice\x1b[2J`)
	assert.NotContains(t, buf.String(), "\x1b")
}

func TestPrintJobFailedEscapesReason(t *testing.T) {
	buf := new(bytes.Buffer)
	app := &App{Out: buf}
	app.printJobFailed(&api.JobFailedEvent{Reason: "oops\x1b]0;pwned\a\r"}, nil)
	assert.Equal(t, `Job failed: oops\x1b]0;pwned\x07\x0d`+"\n", buf.String())
}

func TestWriteResultsEscapesServerText(t *testing.T) {
	buf := new(bytes.Buffer)
	app := &App{Out: buf}
	err := app.writeResults(map[string]string{"job-1": "denied\x1b[1A"})
	assert.Error(t, err)
	assert.Contains(t, buf.String(), `job-1 failed with error denied\x1b[1A`)
	assert.NotContains(t, buf.String(), "\x1b")
}

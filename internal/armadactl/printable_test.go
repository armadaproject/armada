package armadactl

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client/domain"
)

func TestPrintable(t *testing.T) {
	tests := map[string]struct {
		in, want string
	}{
		"plain text is kept":                 {"OOMKilled: exit code 137", "OOMKilled: exit code 137"},
		"newline and tab are kept":           {"line one\n\tline two", "line one\n\tline two"},
		"escape, bell and carriage return":   {"\x1b]0;title\x07done\rover", `\x1b]0;title\x07done\x0dover`},
		"a colour code can't change colours": {"\x1b[31mred\x1b[0m", `\x1b[31mred\x1b[0m`},
		"DEL and a C1 control are escaped":   {"a\x7fb\u009bc", `a\x7fb\x9bc`},
		"other non-ASCII text is kept":       {"Größe: ✓", "Größe: ✓"},
		"an empty string stays empty":        {"", ""},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, printable(tc.in))
		})
	}
}

func TestPrintSummaryEscapesControlCharacters(t *testing.T) {
	buf := new(bytes.Buffer)
	app := &App{Out: buf}
	event := &api.JobCancelledEvent{
		JobId:     "job-1\x1b[2K",
		Created:   protoutil.ToTimestamp(time.Unix(0, 0)),
		Requestor: "alice\x1b]0;pwned\x07",
	}

	app.printSummary(domain.NewWatchContext(), event)

	assert.NotContains(t, buf.String(), "\x1b")
	assert.NotContains(t, buf.String(), "\x07")
	assert.Contains(t, buf.String(), `job id: job-1\x1b[2K`)
	assert.Contains(t, buf.String(), `user: alice\x1b]0;pwned\x07`)
}

func TestWriteResultsEscapesControlCharacters(t *testing.T) {
	buf := new(bytes.Buffer)
	app := &App{Out: buf}

	err := app.writeResults(map[string]string{"job-1": "", "job-2\x1b[1A": "rejected\x1b[2K"})

	assert.Error(t, err)
	assert.NotContains(t, buf.String(), "\x1b")
	assert.Contains(t, buf.String(), `job-2\x1b[1A failed with error rejected\x1b[2K`)
}

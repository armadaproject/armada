package armadactl

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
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

func TestEscapingWriterSplitUTF8(t *testing.T) {
	t.Run("3-byte rune split across two writes", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := NewEscapingWriter(buf)

		// "日本" = \xe6\x97\xa5 \xe6\x9c\xac; split mid-character after 2 bytes of '日'
		n, err := w.Write([]byte("hi \xe6\x97"))
		require.NoError(t, err)
		assert.Equal(t, len("hi \xe6\x97"), n)
		assert.Equal(t, "hi ", buf.String())

		n, err = w.Write([]byte("\xa5\xe6\x9c\xac\x1b[2J"))
		require.NoError(t, err)
		assert.Equal(t, len("\xa5\xe6\x9c\xac\x1b[2J"), n)
		assert.Equal(t, `hi 日本\x1b[2J`, buf.String())
	})

	t.Run("4-byte rune split across three writes", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := NewEscapingWriter(buf)

		// '😀' = \xf0\x9f\x98\x80
		_, err := w.Write([]byte{0xf0})
		require.NoError(t, err)
		assert.Equal(t, "", buf.String())

		_, err = w.Write([]byte{0x9f, 0x98})
		require.NoError(t, err)
		assert.Equal(t, "", buf.String())

		_, err = w.Write([]byte{0x80})
		require.NoError(t, err)
		assert.Equal(t, "😀", buf.String())
	})

	t.Run("incomplete prefix followed by invalid continuation", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := NewEscapingWriter(buf)

		_, err := w.Write([]byte("a\xe6\x97"))
		require.NoError(t, err)
		assert.Equal(t, "a", buf.String())

		_, err = w.Write([]byte("B"))
		require.NoError(t, err)
		assert.Equal(t, `a\xe6\x97B`, buf.String())
	})

	t.Run("invalid byte at end is escaped immediately", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := NewEscapingWriter(buf)

		_, err := w.Write([]byte("a\x9b"))
		require.NoError(t, err)
		assert.Equal(t, `a\x9b`, buf.String())
	})
}

func TestAppNewWrapsOutWithEscapingWriter(t *testing.T) {
	app := New()
	_, ok := app.Out.(*escapingWriter)
	assert.True(t, ok, "App.Out should be wrapped with NewEscapingWriter")
}

func TestPrintSummaryEscapesRequestor(t *testing.T) {
	buf := new(bytes.Buffer)
	app := &App{Out: NewEscapingWriter(buf)}
	app.printSummary(domain.NewWatchContext(), &api.JobPreemptingEvent{
		JobId:     "job-1",
		Created:   protoutil.ToTimestamp(time.Unix(0, 0)),
		Requestor: "alice\x1b[2J",
	})
	assert.Contains(t, buf.String(), `user: alice\x1b[2J`)
	assert.NotContains(t, buf.String(), "\x1b")
}

func TestWriteResultsEscapesServerText(t *testing.T) {
	buf := new(bytes.Buffer)
	app := &App{Out: NewEscapingWriter(buf)}
	err := app.writeResults(map[string]string{"job-1": "denied\x1b[1A"})
	assert.Error(t, err)
	assert.Contains(t, buf.String(), `job-1 failed with error denied\x1b[1A`)
	assert.NotContains(t, buf.String(), "\x1b")
}

func TestCordonQueuesWritesToAppOutAndEscapes(t *testing.T) {
	buf := new(bytes.Buffer)
	app := New()
	app.Out = NewEscapingWriter(buf)
	app.Params.QueueAPI.GetAll = func() ([]*api.Queue, error) {
		return []*api.Queue{{Name: "q1\x1b[31m"}}, nil
	}
	err := app.CordonQueues(&QueueQueryArgs{}, true)
	require.NoError(t, err)
	assert.Contains(t, buf.String(), `q1\x1b[31m`)
	assert.NotContains(t, buf.String(), "\x1b")
}

func TestEmitDocumentControlCharsRoundTrip(t *testing.T) {
	dirty := "q\x1b[2J"
	for _, format := range []OutputFormat{OutputJson, OutputYaml} {
		t.Run(string(format), func(t *testing.T) {
			buf := new(bytes.Buffer)
			app := New()
			app.Out = NewEscapingWriter(buf)
			app.Params.Output = format

			err := app.emitDocument(client.ResourceKindQueue, &api.Queue{Name: dirty})
			require.NoError(t, err)

			out := buf.String()
			assert.NotContains(t, out, "\x1b")

			var parsed api.Queue
			if format == OutputJson {
				require.NoError(t, json.Unmarshal(buf.Bytes(), &parsed), "output must be valid JSON: %s", out)
			} else {
				require.NoError(t, yaml.Unmarshal(buf.Bytes(), &parsed), "output must be valid YAML: %s", out)
			}
			assert.Equal(t, dirty, parsed.Name)
		})
	}
}

func TestEscapeJSONControlChars_WatchRawEvent(t *testing.T) {
	ev := &api.JobFailedEvent{
		JobId:  "job-1",
		Reason: "oom\x1b[2J\x7f\u009b2J",
	}
	raw, err := json.Marshal(ev)
	require.NoError(t, err)

	buf := new(bytes.Buffer)
	_, err = NewEscapingWriter(buf).Write(escapeJSONControlChars(raw))
	require.NoError(t, err)

	out := buf.String()
	assert.NotContains(t, out, "\x1b")
	assert.NotContains(t, out, "\x7f")
	assert.NotContains(t, out, "\u009b")
	assert.Contains(t, out, `\u007f`)
	assert.Contains(t, out, `\u009b`)

	var decoded api.JobFailedEvent
	require.NoError(t, json.Unmarshal(buf.Bytes(), &decoded), "output must be valid JSON: %s", out)
	assert.Equal(t, ev.Reason, decoded.Reason)
}

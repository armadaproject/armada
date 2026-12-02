package armadactl

import (
	"fmt"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"
)

// escapeControlChars escapes the control characters of a string that comes from the server, so that the terminal does
// not interpret them. It keeps newline and tab. Bytes that are not valid UTF-8 are escaped too, because some terminals
// read the bytes 0x80 to 0x9f as control characters.
func escapeControlChars(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case r != '\n' && r != '\t' && unicode.IsControl(r):
			fmt.Fprintf(&b, `\x%02x`, r)
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

type escapingWriter struct {
	w io.Writer
}

// NewEscapingWriter returns a writer that escapes control characters in everything written to it. Each write must hold
// complete UTF-8 sequences. It is meant for the errors that cobra prints, which can contain text from the server.
func NewEscapingWriter(w io.Writer) io.Writer {
	return escapingWriter{w: w}
}

func (e escapingWriter) Write(p []byte) (int, error) {
	if _, err := io.WriteString(e.w, escapeControlChars(string(p))); err != nil {
		return 0, err
	}
	return len(p), nil
}

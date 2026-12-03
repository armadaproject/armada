package armadactl

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"sync"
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

// splitIncompleteUTF8 splits off a trailing incomplete UTF-8 sequence (at most
// utf8.UTFMax-1 bytes) so it can be joined with the next Write.
func splitIncompleteUTF8(data []byte) (complete, pending []byte) {
	n := len(data)
	start := max(0, n-(utf8.UTFMax-1))
	for i := n - 1; i >= start; i-- {
		if utf8.RuneStart(data[i]) {
			if !utf8.FullRune(data[i:]) {
				return data[:i], data[i:]
			}
			return data, nil
		}
	}
	return data, nil
}

type escapingWriter struct {
	mu      sync.Mutex
	w       io.Writer
	pending []byte
}

// NewEscapingWriter returns a writer that escapes control characters in everything written to it.
// Incomplete UTF-8 sequences at the end of a write are buffered until the next write completes them.
func NewEscapingWriter(w io.Writer) io.Writer {
	return &escapingWriter{w: w}
}

func (e *escapingWriter) Write(p []byte) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	data := p
	if len(e.pending) > 0 {
		data = make([]byte, len(e.pending)+len(p))
		copy(data, e.pending)
		copy(data[len(e.pending):], p)
	}

	complete, pending := splitIncompleteUTF8(data)
	if len(complete) > 0 {
		if _, err := io.WriteString(e.w, escapeControlChars(string(complete))); err != nil {
			return 0, err
		}
	}
	e.pending = append(e.pending[:0], pending...)
	return len(p), nil
}

// escapeJSONControlChars escapes DEL (U+007F) and C1 control characters (U+0080..U+009F)
// as \u00XX in serialized JSON. Go's encoding/json leaves them unescaped, which would
// otherwise be rewritten as \xXX (invalid JSON) by escapingWriter.
func escapeJSONControlChars(data []byte) []byte {
	var b bytes.Buffer
	for i := 0; i < len(data); {
		r, size := utf8.DecodeRune(data[i:])
		if r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			if b.Len() == 0 {
				b.Grow(len(data))
				b.Write(data[:i])
			}
			fmt.Fprintf(&b, `\u%04x`, r)
		} else if b.Len() > 0 {
			b.Write(data[i : i+size])
		}
		i += size
	}
	if b.Len() == 0 {
		return data
	}
	return b.Bytes()
}

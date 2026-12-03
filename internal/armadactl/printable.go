package armadactl

import (
	"fmt"
	"strings"
	"unicode"
)

// printable returns s with each control character other than newline and tab written as an escape such as \x1b, so
// that text from the server, a failure reason for example, can't move the cursor, erase a line or set the window title
// of the terminal armadactl prints to.
func printable(s string) string {
	if strings.IndexFunc(s, escaped) < 0 {
		return s
	}
	var b strings.Builder
	for _, r := range s {
		if escaped(r) {
			// unicode.IsControl is true only for C0, DEL and C1, which all fit in two hex digits.
			fmt.Fprintf(&b, `\x%02x`, r)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func escaped(r rune) bool {
	return r != '\n' && r != '\t' && unicode.IsControl(r)
}

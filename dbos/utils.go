package dbos

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// jsonString encodes s as JSON.stringify does: no HTML escapes, and U+2028 and U+2029 as they are.
// A byte that is not valid UTF-8 is kept as it is.
func jsonString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else if r == utf8.RuneError {
				_, size := utf8.DecodeRuneInString(s[i:])
				b.WriteString(s[i : i+size])
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

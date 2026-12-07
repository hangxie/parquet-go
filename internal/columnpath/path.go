// Package columnpath formats Parquet column paths for diagnostics.
package columnpath

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/hangxie/parquet-go/v3/common"
)

// FromInternal displays a mapped column without its schema root, or the root's external name for the root itself.
func FromInternal(names map[string]string, path string) string {
	if external, ok := names[path]; ok {
		path = external
		if _, rest, nested := strings.Cut(path, common.ParGoPathDelimiter); nested {
			path = rest
		}
	}
	return Format(common.StrToPath(path))
}

// Format joins path components with dots, quoting ambiguous names and escaping non-printable bytes.
func Format(parts []string) string {
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteByte('.')
		}
		if needsQuote(part) {
			part = strconv.Quote(part)
		}
		b.WriteString(part)
	}
	return b.String()
}

func needsQuote(name string) bool {
	if name == "" {
		return true
	}
	for len(name) > 0 {
		r, size := utf8.DecodeRuneInString(name)
		if r == '.' || r == '"' || r == '\\' || r == ' ' || !strconv.IsPrint(r) || (r == utf8.RuneError && size == 1) {
			return true
		}
		name = name[size:]
	}
	return false
}

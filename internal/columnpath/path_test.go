package columnpath

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFromInternal(t *testing.T) {
	names := map[string]string{"Root": "root", "Root\x01Literal": "root\x01a.b", "Root\x01A\x01B": "root\x01a\x01b"}
	for _, tc := range []struct{ path, want string }{
		{"Root", "root"},
		{"Root\x01Literal", `"a.b"`},
		{"Root\x01A\x01B", "a.b"},
		{"unknown\x01leaf", "unknown.leaf"},
	} {
		require.Equal(t, tc.want, FromInternal(names, tc.path))
	}
}

func TestFormat(t *testing.T) {
	for _, tc := range []struct {
		parts []string
		want  string
	}{
		{nil, ""},
		{[]string{""}, `""`},
		{[]string{"first name"}, `"first name"`},
		{[]string{" x\tid "}, `" x\tid "`},
		{[]string{"a\nb"}, `"a\nb"`},
		{[]string{"a\x00b"}, `"a\x00b"`},
		{[]string{"a\u2028b"}, `"a\u2028b"`},
		{[]string{"a\xffb"}, `"a\xffb"`},
		{[]string{"部門", "café", "�"}, "部門.café.�"},
		{[]string{"", "a.b", "", ""}, `""."a.b"."".""`},
		{[]string{"customer", "field.id", "value"}, `customer."field.id".value`},
		{[]string{`"a.b"`}, `"\"a.b\""`},
		{[]string{`a\b`}, `"a\\b"`},
		{[]string{"root", "column"}, "root.column"},
	} {
		require.Equal(t, tc.want, Format(tc.parts))
	}
}

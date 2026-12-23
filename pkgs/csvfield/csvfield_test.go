package csvfield_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/csvfield"
)

func TestField(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "empty", value: "", want: ""},
		{name: "plain text", value: "hello world", want: "hello world"},
		{name: "equals", value: "=1+1", want: "'=1+1"},
		{name: "plus", value: "+1", want: "'+1"},
		{name: "minus", value: "-1", want: "'-1"},
		{name: "at", value: "@SUM(A1)", want: "'@SUM(A1)"},
		{name: "tab", value: "\tx", want: "'\tx"},
		{name: "carriage return first", value: "\rx", want: "' x"},
		{name: "trigger inside is plain", value: "a=b+c-d@e", want: "a=b+c-d@e"},
		{name: "leading space then trigger", value: " =1", want: " =1"},
		{name: "full-width equals is not a trigger", value: "＝1", want: "＝1"},
		{name: "newline", value: "a\nb", want: "a b"},
		{name: "carriage return and newline", value: "a\r\nb", want: "a  b"},
		{name: "semicolon", value: "a;b", want: `"a;b"`},
		{name: "comma", value: "a,b", want: `"a,b"`},
		{name: "quote doubling", value: `say "hi"`, want: `"say ""hi"""`},
		{name: "separator plus formula", value: `=HYPERLINK("x";"y")`, want: `"'=HYPERLINK(""x"";""y"")"`},
		{name: "formula and newline", value: "=1\nrow", want: "'=1 row"},
		{name: "newline then equals", value: "\n=1+1", want: "' =1+1"},
		{name: "newline then plus", value: "\n+cmd", want: "' +cmd"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, csvfield.Field(tt.value))
		})
	}
}

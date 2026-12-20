package flagdef_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

func wideFlag(value any) *flagdef.InternalFlag {
	variations := map[string]*any{"big": &value}

	return &flagdef.InternalFlag{Variations: &variations}
}

func wideRule(query string) *flagdef.Rule {
	return &flagdef.Rule{Query: &query}
}

func TestInternalFlag_WideNumberRefusal(t *testing.T) {
	t.Parallel()

	const prefix = flagdef.WideNumberRefusalPrefix

	rules := func(queries ...string) *[]flagdef.Rule {
		out := make([]flagdef.Rule, 0, len(queries))
		for _, query := range queries {
			out = append(out, *wideRule(query))
		}

		return &out
	}

	tests := []struct {
		flag *flagdef.InternalFlag
		name string
		want string
	}{
		{name: "no numbers", flag: &flagdef.InternalFlag{}},
		{name: "max int32 variation", flag: wideFlag(int64(2147483647))},
		{name: "min int32 variation", flag: wideFlag(int64(-2147483648))},
		{
			name: "2^31 variation", flag: wideFlag(int64(2147483648)),
			want: prefix + `variation "big"`,
		},
		{
			name: "min int32 minus one variation", flag: wideFlag(int64(-2147483649)),
			want: prefix + `variation "big"`,
		},
		{
			name: "2^53 variation as uint64", flag: wideFlag(uint64(1) << 53),
			want: prefix + `variation "big"`,
		},
		{
			name: "2^53 variation as int", flag: wideFlag(1 << 53),
			want: prefix + `variation "big"`,
		},
		{name: "float with a fraction above the range", flag: wideFlag(2147483648.5)},
		{
			name: "float with no fraction above the range reads as an integer on the wire",
			flag: wideFlag(1.5e10),
			want: prefix + `variation "big"`,
		},
		{
			name: "float written with a zero fraction reads as an integer", flag: wideFlag(15000000000.0),
			want: prefix + `variation "big"`,
		},
		{
			name: "float written as 1e10 reads as an integer", flag: wideFlag(1e10),
			want: prefix + `variation "big"`,
		},
		{name: "float with no fraction at the max", flag: wideFlag(2147483647.0)},
		{name: "float with no fraction at the min", flag: wideFlag(-2147483648.0)},
		{
			name: "float with no fraction below the min", flag: wideFlag(-2147483649.0),
			want: prefix + `variation "big"`,
		},
		{name: "negative zero variation", flag: wideFlag(math.Copysign(0, -1))},
		{name: "negative zero int variation", flag: wideFlag(0)},
		{
			name: "the first variation by name is told", flag: &flagdef.InternalFlag{Variations: &map[string]*any{
				"b": new(any(int64(1) << 40)), "a": new(any(int64(1) << 41)),
			}},
			want: prefix + `variation "a"`,
		},
		{name: "string and bool variations", flag: wideFlag("2147483648")},
		{
			name: "a number inside an object is read as a float",
			flag: wideFlag(map[string]any{"n": int64(1) << 40}),
		},
		{name: "literal at the max", flag: &flagdef.InternalFlag{Rules: rules("n gt 2147483647")}},
		{name: "literal at the min", flag: &flagdef.InternalFlag{Rules: rules("n lt -2147483648")}},
		{
			name: "literal gt above", flag: &flagdef.InternalFlag{Rules: rules("n gt 2147483648")},
			want: prefix + "rule 0",
		},
		{
			name: "literal ge", flag: &flagdef.InternalFlag{Rules: rules("n ge 4294967297")},
			want: prefix + "rule 0",
		},
		{
			name: "literal lt below", flag: &flagdef.InternalFlag{Rules: rules("n lt -2147483649")},
			want: prefix + "rule 0",
		},
		{
			name: "literal le", flag: &flagdef.InternalFlag{Rules: rules("n le 9007199254740992")},
			want: prefix + "rule 0",
		},
		{
			name: "literal eq", flag: &flagdef.InternalFlag{Rules: rules("n eq 3000000000")},
			want: prefix + "rule 0",
		},
		{
			name: "literal ne", flag: &flagdef.InternalFlag{Rules: rules("n ne 3000000000")},
			want: prefix + "rule 0",
		},
		{
			name: "literal in a list", flag: &flagdef.InternalFlag{Rules: rules("n in [1, 2, 3000000000]")},
			want: prefix + "rule 0",
		},
		{
			name: "integer valued float literal", flag: &flagdef.InternalFlag{Rules: rules("n gt 1E+10")},
			want: prefix + "rule 0",
		},
		{name: "float literal with a fraction", flag: &flagdef.InternalFlag{Rules: rules("n gt 3000000000.5")}},
		{
			name: "literal in a json logic query",
			flag: &flagdef.InternalFlag{Rules: rules(`{">":[{"var":"n"},3000000000]}`)},
			want: prefix + "rule 0",
		},
		{name: "json logic query in range", flag: &flagdef.InternalFlag{Rules: rules(`{">":[{"var":"n"},5]}`)}},
		{
			name: "second rule is told by its index",
			flag: &flagdef.InternalFlag{Rules: rules("n gt 1", "n gt 3000000000")},
			want: prefix + "rule 1",
		},
		{
			name: "literal written with a zero fraction",
			flag: &flagdef.InternalFlag{Rules: rules("n gt 3000000000.0")},
			want: prefix + "rule 0",
		},
		{name: "negative zero literal", flag: &flagdef.InternalFlag{Rules: rules("n gt -0")}},
		{name: "number in a string compared with gt", flag: &flagdef.InternalFlag{Rules: rules(`n gt "3000000000"`)}},
		{name: "big digits in a string", flag: &flagdef.InternalFlag{Rules: rules(`id eq "3000000000"`)}},
		{name: "big digits in an attribute name", flag: &flagdef.InternalFlag{Rules: rules(`attr3000000000 eq 1`)}},
		{name: "attribute name with a dash", flag: &flagdef.InternalFlag{Rules: rules(`sku-3000000000 eq "x"`)}},
		{name: "attribute name with a colon", flag: &flagdef.InternalFlag{Rules: rules(`a:3000000000 pr`)}},
		{
			name: "attribute name with a dot and a dash",
			flag: &flagdef.InternalFlag{Rules: rules(`a.b-3000000000.c eq 1`)},
		},
		{name: "attribute name with an underscore", flag: &flagdef.InternalFlag{Rules: rules(`a_3000000000 eq 1`)}},
		{name: "attribute name ending in digits", flag: &flagdef.InternalFlag{Rules: rules(`sku-3000000000 gt 5`)}},
		{
			name: "number after an attribute name with a dash",
			flag: &flagdef.InternalFlag{Rules: rules(`sku-1 gt 3000000000`)},
			want: prefix + "rule 0",
		},
		{
			name: "number with an exponent sign", flag: &flagdef.InternalFlag{Rules: rules(`n gt 3E+9`)},
			want: prefix + "rule 0",
		},
		{name: "version with a wide major", flag: &flagdef.InternalFlag{Rules: rules(`v gt 3000000000.1.0`)}},
		{name: "version with a wide minor", flag: &flagdef.InternalFlag{Rules: rules(`v gt 1.3000000000.0`)}},
		{name: "version with a wide patch", flag: &flagdef.InternalFlag{Rules: rules(`v gt 1.2.3000000000`)}},
		{
			name: "version next to a wide number",
			flag: &flagdef.InternalFlag{Rules: rules(`v gt 1.2.3 and n gt 3000000000`)},
			want: prefix + "rule 0",
		},
		{
			name: "literal in the default rule", flag: &flagdef.InternalFlag{DefaultRule: wideRule("n gt 3000000000")},
			want: prefix + "the default rule",
		},
		{
			name: "scheduled step with a big variation",
			flag: &flagdef.InternalFlag{Scheduled: &[]flagdef.ScheduledStep{
				{InternalFlag: *wideFlag(int64(1) << 32)},
			}},
			want: prefix + `a scheduled step: variation "big"`,
		},
		{
			name: "scheduled step with a big literal",
			flag: &flagdef.InternalFlag{Scheduled: &[]flagdef.ScheduledStep{
				{Rules: rules("n gt 3000000000")},
			}},
			want: prefix + "a scheduled step: rule 0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.flag.WideNumberRefusal())
		})
	}
}

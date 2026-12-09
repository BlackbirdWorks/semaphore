package jsoncompat_test

import (
	"embed"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

// target is one decoder family: how a document is decoded and what a valid document of it looks like.
type target struct {
	decode func(doc string) decoded
	name   string
	// first is the first member of the valid document, alt a second value for the same name, rest the other members.
	firstKey string
	firstVal string
	altVal   string
	rest     string
	// strKey is a member whose value is a string, intKey one whose value is an integer or any, arrKey a list.
	strKey string
}

// decoded is the value and the error of one decode. The fixtures hold the text of the error as the decoder reports
// it, so the error travels as a value and no helper wraps it.
type decoded struct {
	value any
	err   error
}

func bind[T any](doc string) decoded {
	var out T

	err := helper.DecodeJSON([]byte(doc), &out)

	return decoded{value: out, err: err}
}

func targets() []target {
	flagDoc := `{"variations":{"a":1,"b":2},"targeting":[{"name":"r","query":"q","percentage":{"a":50.5}}],` +
		`"defaultRule":{"variation":"a"},"trackEvents":true,"version":"1","metadata":{"m":1}}`

	return []target{
		{
			name: "all_flags_request", decode: bind[model.AllFlagRequest],
			firstKey: "evaluationContext", firstVal: `{"key":"u","custom":{"a":1,"b":[1,2],"c":12345678901234567890}}`,
			altVal: `{"key":"v"}`, rest: `"user":{"key":"legacy"}`, strKey: "key",
		},
		{
			name: "eval_flag_request", decode: bind[model.EvalFlagRequest],
			firstKey: "evaluationContext", firstVal: `{"key":"u","custom":{"a":1}}`, altVal: `{"key":"v"}`,
			rest: `"defaultValue":{"d":[1.50,2]}`, strKey: "key",
		},
		{
			name: "ofrep_request", decode: bind[model.OFREPEvalFlagRequest],
			firstKey: "context", firstVal: `{"targetingKey":"u","n":12345678901234567890,"f":1.0}`,
			altVal: `{"targetingKey":"v"}`, rest: `"x":1`, strKey: "targetingKey",
		},
		{
			name: "collect_request", decode: bind[model.CollectEvalDataRequest],
			firstKey: "meta", firstVal: `{"app":"x"}`, altVal: `{"app":"y"}`,
			rest: `"events":[{"kind":"feature","key":"k"},{"kind":"tracking"}]`, strKey: "app",
		},
		{
			name: "flag_configuration_request", decode: bind[semaphore.FlagConfigurationRequest],
			firstKey: "flags", firstVal: `["a","b"]`, altVal: `["c"]`, rest: `"z":1`, strKey: "",
		},
		{
			name: "dto_json",
			decode: func(doc string) decoded {
				flags, err := dto.ConvertToFlagStruct([]byte(doc), "json")

				return decoded{value: flags, err: err}
			},
			firstKey: "f",
			firstVal: flagDoc,
			altVal:   `{"variations":{"z":0}}`,
			rest:     `"g":` + flagDoc,
			strKey:   "version",
		},
		{
			name: "flagspec_flags_json",
			decode: func(doc string) decoded {
				flags, info, err := flagspec.UnmarshalFlags([]byte(doc), "json")

				return decoded{value: []any{flags, info}, err: err}
			},
			firstKey: "f",
			firstVal: flagDoc,
			altVal:   `{"variations":{"z":0}}`,
			rest:     `"g":` + flagDoc,
			strKey:   "version",
		},
		{
			name: "flagspec_flagset_json", decode: func(doc string) decoded {
				set, info, err := flagspec.UnmarshalFlagSet([]byte(doc))

				return decoded{value: []any{set, info}, err: err}
			},
			firstKey: "apiVersion", firstVal: `"semaphore/v1"`, altVal: `"semaphore/v2"`,
			rest:   `"kind":"FlagSet","flagSets":[{"name":"s","apiKeys":["k"],"flags":[{"key":"flags/a.yaml"}]}]`,
			strKey: "name",
		},
	}
}

var camel = regexp.MustCompile(`"([a-z])([A-Za-z]*)":`)

func variants(spec *target) []struct{ name, doc string } {
	base := "{" + `"` + spec.firstKey + `":` + spec.firstVal + "," + spec.rest + "}"

	upperFirst := camel.ReplaceAllStringFunc(base, func(m string) string {
		return `"` + strings.ToUpper(m[1:2]) + m[2:]
	})
	snake := regexp.MustCompile(`"([a-z]+)([A-Z])([A-Za-z]*)":`).ReplaceAllStringFunc(base, func(m string) string {
		return strings.ToLower(regexp.MustCompile(`([a-z])([A-Z])`).ReplaceAllString(m, `${1}_${2}`))
	})
	allUpper := camel.ReplaceAllStringFunc(base, strings.ToUpper)

	out := []struct{ name, doc string }{
		{"valid", base},
		{"wrong_case_first_upper", upperFirst},
		{"wrong_case_all_upper", allUpper},
		{"snake_case_names", snake},
		{
			"duplicate_member",
			"{" + `"` + spec.firstKey + `":` + spec.firstVal + `,"` + spec.firstKey + `":` + spec.altVal + "," + spec.rest + "}",
		},
		{"duplicate_member_wrong_case", "{" + `"` + spec.firstKey + `":` + spec.firstVal + `,"` +
			strings.ToUpper(spec.firstKey[:1]) + spec.firstKey[1:] + `":` + spec.altVal + "," + spec.rest + "}"},
		{
			"unknown_member",
			"{" + `"` + spec.firstKey + `":` + spec.firstVal + "," + spec.rest + `,"unknown":{"a":[1]}}`,
		},
		{"null_document", "null"},
		{"empty_object", "{}"},
		{"array_document", "[]"},
		{"number_document", "7"},
		{"empty_input", ""},
		{"trailing_value", base + " " + base},
		{"trailing_garbage", base + "x"},
		{"trailing_comma", strings.TrimSuffix(base, "}") + ",}"},
		{"first_null", "{" + `"` + spec.firstKey + `":null,` + spec.rest + "}"},
		{"first_wrong_type_string", "{" + `"` + spec.firstKey + `":"text",` + spec.rest + "}"},
		{"first_wrong_type_number", "{" + `"` + spec.firstKey + `":12,` + spec.rest + "}"},
		{"first_empty_array", "{" + `"` + spec.firstKey + `":[],` + spec.rest + "}"},
		{"first_empty_object", "{" + `"` + spec.firstKey + `":{},` + spec.rest + "}"},
		{
			"escaped_lone_surrogate",
			"{" + `"` + spec.firstKey + `":` + spec.firstVal + `,"unknownS":"\ud800A",` + spec.rest + "}",
		},
		{"leading_bom", "\xef\xbb\xbf" + base},
		{
			"nesting_deep",
			"{" + `"` + spec.firstKey + `":` + strings.Repeat(
				"[",
				1500,
			) + strings.Repeat(
				"]",
				1500,
			) + "," + spec.rest + "}",
		},
		{"huge_exponent", strings.Replace(base, "1.0", "1e400", 1)},
		{"number_with_plus", strings.Replace(base, "1.0", "+1", 1)},
		{"number_leading_zero", strings.Replace(base, "1.0", "01", 1)},
		{"control_char_in_string", strings.Replace(base, `"u"`, "\"u\x01\"", 1)},
		{"tab_whitespace", strings.ReplaceAll(base, ",", ",\t\n ")},
	}

	if spec.strKey != "" {
		out = append(
			out,
			struct{ name, doc string }{
				"invalid_utf8_in_value",
				strings.Replace(base, `"`+spec.strKey+`":`, `"`+spec.strKey+`":"a`+"\xff"+`b","z":`, 1),
			},
			struct{ name, doc string }{
				"invalid_utf8_in_name",
				strings.Replace(base, `"`+spec.strKey+`"`, `"`+spec.strKey+"\xff"+`"`, 1),
			},
		)
	}

	return out
}

func render(value any) string {
	out, err := yaml.Marshal(value)
	if err != nil {
		return "unrenderable: " + err.Error()
	}

	return string(out)
}

// What each decoder accepts, and the value it reads, is pinned for the inputs that GO Feature Flag accepts (wrong
// case, snake case, duplicate members, invalid UTF-8, unknown members, null for lists, large numbers).
func TestDecoders_Inputs(t *testing.T) {
	t.Parallel()

	var results, errTexts strings.Builder

	for _, tg := range targets() {
		_, _ = results.WriteString("######## " + tg.name + "\n")
		_, _ = errTexts.WriteString("######## " + tg.name + "\n")

		for _, variant := range variants(&tg) {
			got := tg.decode(variant.doc)

			value, err := got.value, got.err
			if err != nil {
				fmt.Fprintf(&results, "== %s\nERROR\n", variant.name)
				fmt.Fprintf(&errTexts, "== %s\n%s\n", variant.name, err)

				continue
			}

			fmt.Fprintf(&results, "== %s\nOK\n%s", variant.name, render(value))
		}
	}

	fixture.Assert(t, fixturesFS, "input.txt", results.String())
	fixture.Assert(t, fixturesFS, "input_errors.txt", errTexts.String())

	require.NotEmpty(t, targets())
}

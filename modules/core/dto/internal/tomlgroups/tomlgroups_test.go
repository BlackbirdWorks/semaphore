package tomlgroups_test

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/dto/internal/tomlgroups"
)

const (
	secondFlag = "[b]\n"
	oneFlag    = "[a]\n"
	twoFlags   = "[a]\n[b]\n"
)

// wholeTOML is the decode of a flag file by the library in one piece, the decode that groups must agree with.
func wholeTOML(data []byte) (map[string]dto.DTO, error) {
	var out map[string]dto.DTO

	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.EnableUnmarshalerInterface()

	err := dec.Decode(&out)
	if err != nil {
		return out, fmt.Errorf("decode toml: %w", err)
	}

	return out, nil
}

// groupedTOML is what the loader does with a file when it cuts it into groups of size flags: the flags of its groups
// put together. It is false when the loader decodes the file whole (no cut, or a group that does not decode).
func groupedTOML(data []byte, size int) (map[string]dto.DTO, bool) {
	groups := tomlgroups.Cut(data, size)
	if len(groups) < 2 {
		return nil, false
	}

	merged := map[string]dto.DTO{}

	for _, group := range groups {
		part, err := wholeTOML(group)
		if err != nil {
			return nil, false
		}

		maps.Copy(merged, part)
	}

	return merged, true
}

// dump is a value written out with its Go types, pointers followed and keys sorted, so that two values are the same
// when their dumps are (a NaN is the same as a NaN here, as it is not for [reflect.DeepEqual]).
func dump(out *strings.Builder, val reflect.Value) {
	switch val.Kind() {
	case reflect.Invalid:
		_, _ = out.WriteString("invalid")
	case reflect.Pointer, reflect.Interface:
		if val.IsNil() {
			_, _ = out.WriteString("nil")

			return
		}

		_, _ = out.WriteString(val.Type().String() + "&")
		dump(out, val.Elem())
	case reflect.Map:
		keys := val.MapKeys()

		slices.SortFunc(keys, func(a, b reflect.Value) int { return cmp.Compare(fmt.Sprint(a), fmt.Sprint(b)) })

		_, _ = out.WriteString(val.Type().String() + "{")

		for _, key := range keys {
			dump(out, key)
			_, _ = out.WriteString(":")
			dump(out, val.MapIndex(key))
			_, _ = out.WriteString(",")
		}

		_, _ = out.WriteString("}")
	case reflect.Slice, reflect.Array:
		_, _ = out.WriteString(val.Type().String() + "[")

		for i := range val.Len() {
			dump(out, val.Index(i))
			_, _ = out.WriteString(",")
		}

		_, _ = out.WriteString("]")
	case reflect.Struct:
		_, _ = out.WriteString(val.Type().String() + "{")

		for i := range val.NumField() {
			_, _ = out.WriteString(val.Type().Field(i).Name + "=")
			dump(out, val.Field(i))
			_, _ = out.WriteString(",")
		}

		_, _ = out.WriteString("}")
	case reflect.Float32, reflect.Float64, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr, reflect.Bool,
		reflect.String:
		dumpScalar(out, val)
	case reflect.Complex64, reflect.Complex128, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		_, _ = out.WriteString(val.Type().String())
	}
}

// dumpScalar writes a number, a boolean or a string with its Go type.
func dumpScalar(out *strings.Builder, val reflect.Value) {
	switch val.Kind() {
	case reflect.Float32, reflect.Float64:
		_, _ = out.WriteString(val.Type().String() + strconv.FormatFloat(val.Float(), 'g', -1, 64))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		_, _ = out.WriteString(val.Type().String() + strconv.FormatInt(val.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		_, _ = out.WriteString(val.Type().String() + strconv.FormatUint(val.Uint(), 10))
	case reflect.Bool:
		_, _ = out.WriteString(strconv.FormatBool(val.Bool()))
	case reflect.String:
		_, _ = out.WriteString(strconv.Quote(val.String()))
	case reflect.Invalid, reflect.Complex64, reflect.Complex128, reflect.Array, reflect.Chan, reflect.Func,
		reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice, reflect.Struct, reflect.UnsafePointer:
	}
}

func dumped(flags map[string]dto.DTO) string {
	var out strings.Builder

	dump(&out, reflect.ValueOf(flags))

	return out.String()
}

// sameDecode reports what is wrong when the file, cut in groups of size flags, is read otherwise than whole: nothing
// when the loader would decode the file whole, or when the flags are the same ones.
func sameDecode(data []byte, size int) string {
	grouped, isGrouped := groupedTOML(data, size)
	if !isGrouped {
		return ""
	}

	whole, err := wholeTOML(data)
	if err != nil {
		return "the groups decode, the whole file does not: " + err.Error()
	}

	if dumped(whole) != dumped(grouped) {
		return "the flags differ"
	}

	return ""
}

// tomlGen writes TOML flag files of the shapes that make a cut wrong, at random, from a seed.
type tomlGen struct {
	rng    *rand.Rand
	bodies []string
	risky  []string
	odd    []string
}

func newTOMLGen(seed uint64) *tomlGen {
	return &tomlGen{rng: rand.New(rand.NewPCG(seed, 7)), bodies: bodies(), risky: risky(), odd: oddNames()}
}

// oddNames are flag names written as a table header would write them.
func oddNames() []string {
	return []string{`a`, `"a.b"`, `'[x]'`, `"["`, `"é ü"`, `"a b"`, `"q\"x"`, `'c#d'`, `A`, `"a"`, `"é"`, `b`}
}

// bodies are keys and tables of a flag, written under its header; %s is the name of the flag.
func bodies() []string {
	return []string{
		"trackEvents = true\n",
		"variations.A = true\nvariations.B = false\n",
		"variations = {A = true, B = false}\n",
		"[%s.variations]\nA = true\nB = 2\n",
		"[%s.defaultRule]\nvariation = \"A\"\n",
		"[[%s.targeting]]\nquery = 'age gt 3'\nvariation = \"A\"\n",
		"[[%s.targeting]]\nquery = '''\n[fake]\n[[fake]]\n'''\nvariation = \"A\"\n",
		"# [fake]\n# [[%s]]\n",
		"[%s.metadata]\nnote = \"\"\"\n[fake]\n[[fake]]\n\"\"\"\nn = 9223372036854775807\n",
		"[%s.metadata]\nd = 2030-01-01\nt = 12:00:00\nl = 2030-01-01T12:00:00\no = 2030-01-01T12:00:00+02:00\n",
		"[[%s.scheduledRollout]]\ndate = 2030-01-01T12:00:00\n[%s.scheduledRollout.defaultRule]\nvariation = \"A\"\n",
		"[%s.experimentation]\nstart = 2030-01-01\nend = \"2031-01-01T00:00:00Z\"\n",
		"",
	}
}

// risky are bodies that the library or the flag types refuse.
func risky() []string {
	return []string{
		"[%s.metadata]\nn = 9223372036854775808\n",
		"[%s.variations]\nA = nan\nB = inf\n",
		"[%s.defaultRule]\nvariation = 5\n",
		"[%s.metadata]\nt = 12:00:00\nl = 2030-01-01T12:00:00\no = 2030-01-01T12:00:00+02:00\n",
	}
}

// header is the table header of the flag called name, with an optional rest of the path.
func header(name, rest string) string {
	if rest == "" {
		return "[" + name + "]\n"
	}

	return "[" + name + "." + rest + "]\n"
}

// flag is the text of a flag, and the text that is written for it far from it.
func (g *tomlGen) flag(name string) (string, string) {
	var out, late strings.Builder

	_, _ = out.WriteString(header(name, ""))

	for _, pick := range g.rng.Perm(len(g.bodies))[:g.rng.IntN(4)] {
		body := g.bodies[pick]
		if g.rng.IntN(40) == 0 {
			body = g.risky[g.rng.IntN(len(g.risky))]
		}

		text := strings.ReplaceAll(body, "%s", name)

		switch {
		case g.rng.IntN(12) == 0:
			_, _ = late.WriteString(text) // written in a second place, far from the flag
		case g.rng.IntN(15) == 0 && strings.HasPrefix(text, "["):
			_, _ = out.WriteString(text) // a sub-table first: the table of the flag comes later
		default:
			_, _ = out.WriteString(text)
		}
	}

	return out.String(), late.String()
}

// name is the name of the flag i of a file: the usual one, or one that repeats, differs in case, is quoted or is odd.
func (g *tomlGen) name(i int) string {
	name := "f" + strconv.Itoa(i)

	switch pick := g.rng.IntN(30); {
	case pick == 0 && g.rng.IntN(2) == 0:
		return g.odd[g.rng.IntN(len(g.odd))]
	case pick == 1 && i > 0 && g.rng.IntN(2) == 0:
		return "f" + strconv.Itoa(g.rng.IntN(i)) // a name that is written again
	case pick == 2 && g.rng.IntN(2) == 0:
		return strings.ToUpper(name)
	case pick == 3:
		return `"` + name + `"`
	}

	return name
}

// form gives the text its line ends, a byte order mark or the lack of a final line end, now and then.
func (g *tomlGen) form(text string) string {
	switch g.rng.IntN(40) {
	case 0, 3:
		return strings.ReplaceAll(text, "\n", "\r\n")
	case 1:
		return "\ufeff" + text
	case 2:
		return strings.TrimSuffix(text, "\n")
	}

	return text
}

// fault breaks the text at a place, now and then: a byte is dropped, a bad header is put in, a byte is replaced.
func (g *tomlGen) fault(data []byte) []byte {
	if g.rng.IntN(6) != 0 || len(data) == 0 {
		return data
	}

	pos := g.rng.IntN(len(data))

	switch g.rng.IntN(3) {
	case 0:
		return append(data[:pos:pos], data[pos+1:]...)
	case 1:
		return append(data[:pos:pos], append([]byte("\n[x"), data[pos:]...)...)
	default:
		data[pos] = "[]=\"'#.\n"[g.rng.IntN(8)]

		return data
	}
}

// doc is a flag file of count flags with names that repeat now and then, with the faults a file may have.
func (g *tomlGen) doc(count int) []byte {
	var out, far strings.Builder

	if g.rng.IntN(20) == 0 {
		_, _ = out.WriteString("a.b.c = 1\n")
	}

	for i := range count {
		here, late := g.flag(g.name(i))
		_, _ = out.WriteString(here)
		_, _ = far.WriteString(late)
	}

	return g.fault([]byte(g.form(out.String() + far.String())))
}

// The flags of a file that is cut in groups are the flags of the file read whole, for files of every shape that
// makes a cut wrong, and for every size of group (the loader decodes whole what it cannot cut).
func TestTOMLGroupsAgreeWithWholeDecode(t *testing.T) {
	t.Parallel()

	const (
		files   = 5000
		workers = 8
	)

	for worker := range workers {
		t.Run(fmt.Sprintf("seed %d", worker), func(t *testing.T) {
			t.Parallel()

			gen := newTOMLGen(uint64(worker))

			for range files / workers {
				data := gen.doc(1 + gen.rng.IntN(14))

				for _, size := range []int{1, 2, 3, 5} {
					if diff := sameDecode(data, size); diff != "" {
						require.Failf(t, diff, "size %d\n%s", size, data)
					}
				}
			}
		})
	}
}

// leanFlags is count flags of one table each, so that a whole decode of many of them is not too slow for a test.
func leanFlags(count int) string {
	var doc strings.Builder

	for i := range count {
		fmt.Fprintf(&doc, "[t-%d]\ntrackEvents = true\n", i)
	}

	return doc.String()
}

// A flag that is written twice is never read as two flags: the file is refused, for a repeat that is 0, 1, 63, 64,
// 65, 129 or 10,000 flags away, with the error, the key and the place of the file read whole. A flag that is written
// in two places without being defined twice is read, in the flags of the file read whole.
func TestConvertToFlagStructTOMLRepeatAcrossGroups(t *testing.T) {
	t.Parallel()

	for _, apart := range []int{0, 1, 2, 63, 64, 65, 129, 10000} {
		t.Run(strconv.Itoa(apart), func(t *testing.T) {
			t.Parallel()

			base := leanFlags(apart + 1)

			// the first table of the file, defined again after apart other flags
			redefined := base + "[t-0]\ntrackEvents = true\n"

			_, wholeErr := wholeTOML([]byte(redefined))
			require.Error(t, wholeErr)

			_, err := dto.ConvertToFlagStruct([]byte(redefined), "toml")
			require.Error(t, err)
			assert.Contains(t, err.Error(), wholeErr.Error())

			want, ok := errors.AsType[*toml.DecodeError](wholeErr)
			require.True(t, ok)

			got, ok := errors.AsType[*toml.DecodeError](err)
			require.True(t, ok)

			wantRow, wantCol := want.Position()
			gotRow, gotCol := got.Position()
			assert.Equal(t, []int{wantRow, wantCol}, []int{gotRow, gotCol})
			assert.Equal(t, want.Key(), got.Key())

			// a sub-table of the first flag, written far from it, is legal
			legal := base + "[t-0.metadata]\nowner = \"x\"\n"
			wantFlags, err := wholeTOML([]byte(legal))
			require.NoError(t, err)

			gotFlags, err := dto.ConvertToFlagStruct([]byte(legal), "toml")
			require.NoError(t, err)
			assert.Equal(t, dumped(wantFlags), dumped(gotFlags))
			assert.Equal(t, map[string]any{"owner": "x"}, *gotFlags["t-0"].Metadata)
		})
	}
}

// The cuts of a file are made where the parser of the library finds the header of a flag, so a library that reads a
// position differently fails here and not by serving the wrong flags.
func TestTOMLGroupsCuts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		doc  string
		want []string
		size int
	}{
		{
			name: "a flag with its sub-tables travels together",
			doc:  "[a]\nx = 1\n[b]\n[b.c]\n[[b.d]]\n[c]\n[d]\n",
			size: 2,
			want: []string{"[a]\nx = 1\n[b]\n[b.c]\n[[b.d]]\n", "[c]\n[d]\n"},
		},
		{name: "one flag a group", doc: "[a]\n[b]\n[c]\n", size: 1, want: []string{oneFlag, secondFlag, "[c]\n"}},
		{
			name: "line ends are CRLF",
			doc:  "[a]\r\n[b]\r\n[c]\r\n",
			size: 1,
			want: []string{"[a]\r\n", "[b]\r\n", "[c]\r\n"},
		},
		{name: "no final newline", doc: "[a]\n[b]", size: 1, want: []string{oneFlag, "[b]"}},
		{
			name: "a comment goes with the flag before",
			doc:  "# c\n[a]\n# d\n[b]\n",
			size: 1,
			want: []string{"# c\n[a]\n# d\n", secondFlag},
		},
		{
			name: "an indented header is cut at its line",
			doc:  "[a]\n  [b]\n",
			size: 1,
			want: []string{oneFlag, "  [b]\n"},
		},
		{
			name: "a header in a string or a comment is not one",
			doc:  "[a]\ns = '''\n[b]\n'''\n# [c]\n[d]\n[e]\n",
			size: 2,
			want: []string{"[a]\ns = '''\n[b]\n'''\n# [c]\n[d]\n", "[e]\n"},
		},
		{
			name: "quoted names",
			doc:  "[\"a.b\"]\n[\"a.b\".c]\n['[x]']\n[\"[\"]\n",
			size: 2,
			want: []string{"[\"a.b\"]\n[\"a.b\".c]\n['[x]']\n", "[\"[\"]\n"},
		},
		{
			name: "a quoted name is the same as the bare one",
			doc:  "[a]\n[\"a\"]\n[b]\n",
			size: 1,
			want: []string{"[a]\n[\"a\"]\n", secondFlag},
		},
		{
			name: "a dotted key of a flag",
			doc:  "[a]\nb.c = 1\n[d]\n",
			size: 1,
			want: []string{"[a]\nb.c = 1\n", "[d]\n"},
		},
		{name: "a group is as big as the file", doc: twoFlags, size: 2, want: nil},
		{name: "a key before the first table", doc: "x = 1\n[a]\n[b]\n", size: 1, want: nil},
		{name: "a dotted key before the first table", doc: "a.b = 1\n[a]\n[b]\n", size: 1, want: nil},
		{name: "a flag written in two places", doc: "[a]\n[b]\n[a.c]\n", size: 1, want: nil},
		{name: "a flag defined again", doc: "[a]\n[b]\n[a]\n", size: 1, want: nil},
		{name: "a syntax error", doc: "[a]\n[b]\n[c\n", size: 1, want: nil},
		{name: "a byte order mark", doc: "\ufeff[a]\n[b]\n", size: 1, want: nil},
		{name: "no group", doc: twoFlags, size: 0, want: nil},
		{name: "empty", doc: "", size: 1, want: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got []string

			for _, group := range tomlgroups.Cut([]byte(tt.doc), tt.size) {
				got = append(got, string(group))
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

// A file that the groups and the whole decode read differently is a flag served wrong: for every input, the flags of
// the groups are the flags of the whole file, or the file is decoded whole.
func FuzzTOMLGroups(f *testing.F) {
	gen := newTOMLGen(1)

	for range 40 {
		f.Add(gen.doc(1+gen.rng.IntN(10)), uint8(gen.rng.IntN(5)))
	}

	for _, doc := range []string{
		"", twoFlags, "[a]\n[b]\n[a]\n", "[a]\n[b]\n[a.c]\n", "x = 1\n[a]\n[b]\n", "a.b.c = 1\n[b]\n",
		"[a]\r\n[b]\r\n", "\ufeff[a]\n[b]\n", "[a]\n[b]", "[a]\n[A]\n[b]\n", "[a]\n[b]\na = 1\n[a]\n",
		"[\"a.b\"]\n['[x]']\n[\"[\"]\n", "[a]\ns = '''\n[b]\n[[c]]\n'''\n[d]\n", "[a]\n# [b]\n[c]\n",
		"[a]\nb = nan\n[c]\nd = inf\n[e]\n", "[a]\nn = 9223372036854775808\n[b]\n", "[a]\n[b]\n[c\n",
		"[a]\n[b]\nd = 2030-01-01T12:00:00\n[c]\nd = 07:32:00\n", "[a.b]\n[c]\n[a]\n", "[[a]]\n[[a]]\n[b]\n",
		"[a]\n[[a]]\n[b]\n",
	} {
		f.Add([]byte(doc), uint8(0))
		f.Add([]byte(doc), uint8(1))
	}

	f.Fuzz(func(t *testing.T, data []byte, size uint8) {
		if diff := sameDecode(data, 1+int(size)%5); diff != "" {
			require.Failf(t, diff, "%q", data)
		}
	})
}

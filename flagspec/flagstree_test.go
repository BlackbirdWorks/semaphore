package flagspec_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
)

const flagAX = "a: {x: 1}\n"

const flagAnchoredX = "a: {x: &n 1}\n"

const treeFlagText = "variations: {v: 1}\ndefaultRule: {variation: v}\n"

func entryNames(entries []flagspec.FlagEntry) []string {
	names := make([]string, 0, len(entries))

	for i := range entries {
		names = append(names, entries[i].Name)
	}

	return names
}

func TestFlagsTree_Entries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		data      string
		wantNames []string
		wantPlain bool
	}{
		{
			name:      "a plain mapping, sorted by name",
			data:      "b:\n  x: 1\na:\n  y: 2\n",
			wantNames: []string{"a", "b"},
			wantPlain: true,
		},
		{name: "quoted keys are strings", data: "\"b\": 1\n'a': 2\n", wantNames: []string{"a", "b"}, wantPlain: true},
		{
			name:      "a null value is a flag without fields",
			data:      "a:\nb: 1\n",
			wantNames: []string{"a", "b"},
			wantPlain: true,
		},
		{name: "an empty file", data: "", wantPlain: false},
		{name: "a list", data: "- a\n- b\n"},
		{name: "a scalar", data: "just text\n"},
		{name: "a merge key", data: "base: &b {x: 1}\nc:\n  <<: *b\n"},
		{name: "an alias in a value", data: "a: &a {x: 1}\nb: *a\n"},
		{name: "an alias deep in a value", data: "a: &a 1\nb:\n  c: [*a]\n"},
		{name: "a duplicate key", data: "a: 1\nb: 2\na: 3\n"},
		{name: "a key that is a number", data: "1: a\n"},
		{name: "a key that is null", data: "~: a\n"},
		{name: "a key that is a list", data: "? [a]\n: b\n"},
		{name: "a tagged mapping", data: "!!set {a, b}\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tree, err := flagspec.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			entries, plain := tree.Entries()

			assert.Equal(t, tt.wantPlain, plain)

			if tt.wantNames == nil {
				assert.Empty(t, entries)

				return
			}

			assert.Equal(t, tt.wantNames, entryNames(entries))
		})
	}
}

func TestFlagsTree_Entries_Digest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		first      string
		second     string
		firstName  string
		secondName string
		wantSame   bool
	}{
		{name: "the same text", first: "a: {x: 1, y: [1, 2]}\n", second: "a: {x: 1, y: [1, 2]}\n", wantSame: true},
		{
			name:     "other lines, comments and other flags around",
			first:    flagAX,
			second:   "# top\nz: 1\n\na:   {x: 1}   # end\n",
			wantSame: true,
		},
		{
			name:       "another name, same value",
			first:      flagAX,
			second:     "b: {x: 1}\n",
			secondName: "b",
			wantSame:   true,
		},
		{name: "one byte of a number", first: flagAX, second: "a: {x: 2}\n"},
		{name: "one byte of a key", first: flagAX, second: "a: {y: 1}\n"},
		{name: "a quoted number is a string", first: flagAX, second: "a: {x: '1'}\n"},
		{name: "the order of the keys is a different text", first: "a: {x: 1, y: 2}\n", second: "a: {y: 2, x: 1}\n"},
		{name: "a value split another way", first: "a: [ab, c]\n", second: "a: [a, bc]\n"},
		{name: "a text that looks like two", first: "a: [\"a\", \"b\"]\n", second: "a: [\"a\\\", \\\"b\"]\n"},
		{name: "a list in a list", first: "a: [[1], 2]\n", second: "a: [[1, 2]]\n"},
		{name: "a flow and a block mapping", first: flagAX, second: "a:\n  x: 1\n"},
		{name: "an anchor on a scalar", first: flagAX, second: flagAnchoredX},
		{name: "an anchor on a mapping", first: flagAX, second: "a: &m {x: 1}\n"},
		{name: "another anchor name", first: flagAnchoredX, second: "a: {x: &m 1}\n"},
		{name: "the same anchor", first: flagAnchoredX, second: "a: {x: &n 1}  # c\n", wantSame: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			digest := func(data, name string) [32]byte {
				tree, err := flagspec.ParseFlagsTree([]byte(data))
				require.NoError(t, err)

				entries, plain := tree.Entries()
				require.True(t, plain)

				for i := range entries {
					if entries[i].Name == name {
						return entries[i].Digest
					}
				}

				require.FailNow(t, "no flag of that name", name)

				return [32]byte{}
			}

			firstName, secondName := "a", tt.secondName
			if secondName == "" {
				secondName = "a"
			}

			assert.Equal(t, tt.wantSame, digest(tt.first, firstName) == digest(tt.second, secondName))
		})
	}
}

func TestFlagsTree_Single(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		data       string
		wantSingle bool
	}{
		{name: "one document", data: "a: {}\n", wantSingle: true},
		{name: "an empty file", data: "", wantSingle: true},
		{name: "two documents", data: "a: {}\n---\nb: {}\n"},
		{name: "a second document that is broken", data: "a: {}\n---\nb: [\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tree, err := flagspec.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			assert.Equal(t, tt.wantSingle, tree.Single())

			_, unknownErr := tree.UnknownFields()
			assert.Equal(
				t,
				!tt.wantSingle,
				unknownErr != nil,
				"a file with a second document reports no unknown fields",
			)
		})
	}
}

func TestParseFlagsTree_Error(t *testing.T) {
	t.Parallel()

	_, err := flagspec.ParseFlagsTree([]byte("a: [\n"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "yaml: line")
}

// TestFlagsTree_CheckEntry reads every flag of a file as the whole-file reader does: the unknown fields of the
// flags, put together in the order of the names, are the ones of [flagspec.UnmarshalFlags], and a flag that the
// whole-file reader refuses is refused.
func TestFlagsTree_CheckEntry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		data string
	}{
		{
			name: "no unknown field",
			data: "a: {" + strings.TrimSpace(strings.ReplaceAll(treeFlagText, "\n", ", ")) + "}\n",
		},
		{
			name: "unknown fields in two flags",
			data: "b:\n  extra: 1\n  variations: {v: 1}\na:\n  other: {x: [1]}\n  variations: {v: 1}\n",
		},
		{name: "an unknown field in a list", data: "a:\n  rules:\n    - name: r\n      bogus: 1\n"},
		{name: "a field of the wrong type", data: "a:\n  disable: [1]\n"},
		{name: "a number out of range", data: "a:\n  version: 1\n  metadata: {n: 1e999}\n"},
		{name: "a timestamp that is not one", data: "a:\n  scheduled:\n    - date: nope\n"},
		{name: "null flags", data: "a:\nb: ~\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want, wantInfo, wantErr := flagspec.UnmarshalFlags([]byte(tt.data), flagspec.FormatYAML)
			_ = want

			tree, err := flagspec.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			entries, plain := tree.Entries()
			require.True(t, plain)

			var (
				unknown []string
				steps   int
				failed  error
			)

			for i := range entries {
				check, checkErr := tree.CheckEntry(&entries[i])
				if checkErr != nil {
					failed = checkErr

					break
				}

				unknown = append(unknown, check.Unknown...)
				steps += check.Steps
			}

			if wantErr != nil {
				require.Error(t, failed, "a file that the whole-file reader refuses")

				return
			}

			require.NoError(t, failed)
			assert.Equal(t, wantInfo.UnknownFields, unknown)
			assert.False(t, flagspec.StepsExceeded(steps))
		})
	}
}

func TestStepsExceeded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		steps int
		want  bool
	}{
		{name: "no steps", steps: 0},
		{name: "a few", steps: 1000},
		{name: "the most the check allows, with the step of the top level", steps: 999_999},
		{name: "one more", steps: 1_000_000, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, flagspec.StepsExceeded(tt.steps))
		})
	}
}

// TestFlagsTree_DecodeEntries decodes only the entries it is given, with the values of the whole file.
func TestFlagsTree_DecodeEntries(t *testing.T) {
	t.Parallel()

	data := "a: {x: 1}\nb: {x: 2}\nc: {x: 3}\n"

	tree, err := flagspec.ParseFlagsTree([]byte(data))
	require.NoError(t, err)

	entries, plain := tree.Entries()
	require.True(t, plain)

	type value struct {
		X int `yaml:"x"`
	}

	tests := []struct {
		want    map[string]value
		name    string
		pick    []int
		wantErr bool
	}{
		{name: "no entry", pick: nil, want: map[string]value{}},
		{name: "the middle one", pick: []int{1}, want: map[string]value{"b": {X: 2}}},
		{name: "the first and the last", pick: []int{0, 2}, want: map[string]value{"a": {X: 1}, "c": {X: 3}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			picked := make([]flagspec.FlagEntry, 0, len(tt.pick))
			for _, index := range tt.pick {
				picked = append(picked, entries[index])
			}

			got := map[string]value{}

			require.NoError(t, tree.DecodeEntries(picked, &got))
			assert.Equal(t, tt.want, got)
		})
	}

	// a value of the wrong type is an error
	wrong := map[string]struct{ X []int }{}
	require.Error(t, tree.DecodeEntries(entries, &wrong))
}

// TestFlagsTree_Hostile reads shapes that make a reader do more work than its input, once: the digest of a text with
// nothing in common with the others, a deep value and a mapping of many keys.
func TestFlagsTree_Hostile(t *testing.T) {
	t.Parallel()

	var many strings.Builder

	for i := range 20000 {
		fmt.Fprintf(&many, "k%d: {x: %d}\n", i, i)
	}

	tests := []struct {
		name      string
		data      string
		wantCount int
	}{
		{name: "many flags", data: many.String(), wantCount: 20000},
		{
			name:      "a deep value",
			data:      "a: " + strings.Repeat("[", 5000) + strings.Repeat("]", 5000) + "\n",
			wantCount: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tree, err := flagspec.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			entries, plain := tree.Entries()
			require.True(t, plain)
			assert.Len(t, entries, tt.wantCount)

			for i := range entries {
				//nolint:errcheck // test exercises state transition or checks returned value directly
				_, _ = tree.CheckEntry(&entries[i])
			}
		})
	}
}

// TestFlagsTree_DecodeEntries_Many decodes more entries than one chunk holds, and all of them arrive.
func TestFlagsTree_DecodeEntries_Many(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		count int
	}{
		{name: "one chunk", count: 100},
		{name: "exactly two chunks", count: 256},
		{name: "a chunk and one", count: 129},
		{name: "many chunks", count: 20000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var data strings.Builder

			for i := range tt.count {
				fmt.Fprintf(&data, "k%d: {x: %d}\n", i, i)
			}

			tree, err := flagspec.ParseFlagsTree([]byte(data.String()))
			require.NoError(t, err)

			entries, plain := tree.Entries()
			require.True(t, plain)

			got := map[string]struct{ X int }{}

			require.NoError(t, tree.DecodeEntries(entries, &got))
			require.Len(t, got, tt.count)
			assert.Equal(t, tt.count-1, got[fmt.Sprintf("k%d", tt.count-1)].X)
			assert.Equal(t, 0, got["k0"].X)
		})
	}
}

// TestFlagsTree_LibraryErrors checks that each reader reports the error of the YAML library with its text unchanged,
// and that [errors.As] still reaches the type of the library error.
func TestFlagsTree_LibraryErrors(t *testing.T) {
	t.Parallel()

	type value struct {
		X int `yaml:"x"`
	}

	// outcome carries the error of the reader as a value: the test asserts that the error is the one of the library,
	// not wrapped by the helper that runs the reader.
	type outcome struct{ err error }

	tests := []struct {
		run      func(t *testing.T) outcome
		libError func() error
		name     string
		wantType bool
	}{
		{
			name: "ParseFlagsTree, a syntax error",
			run: func(*testing.T) outcome {
				_, err := flagspec.ParseFlagsTree([]byte("a: [\n"))

				return outcome{err: err}
			},
			libError: func() error {
				var doc yaml.Node

				return yaml.NewDecoder(strings.NewReader("a: [\n")).Decode(&doc)
			},
		},
		{
			name: "Decode, a value of the wrong type",
			run: func(t *testing.T) outcome {
				t.Helper()

				tree, err := flagspec.ParseFlagsTree([]byte("a: {x: text}\n"))
				require.NoError(t, err)

				return outcome{err: tree.Decode(&map[string]value{})}
			},
			libError: func() error { return yaml.Unmarshal([]byte("a: {x: text}\n"), &map[string]value{}) },
			wantType: true,
		},
		{
			name: "DecodeEntries, a value of the wrong type",
			run: func(t *testing.T) outcome {
				t.Helper()

				tree, err := flagspec.ParseFlagsTree([]byte("a: {x: text}\n"))
				require.NoError(t, err)

				entries, plain := tree.Entries()
				require.True(t, plain)

				return outcome{err: tree.DecodeEntries(entries, &map[string]value{})}
			},
			libError: func() error { return yaml.Unmarshal([]byte("a: {x: text}\n"), &map[string]value{}) },
			wantType: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.run(t).err
			want := tt.libError()

			require.Error(t, got)
			require.Error(t, want)
			assert.Equal(t, want.Error(), got.Error())
			require.Error(t, errors.Unwrap(got))

			var typeErr *yaml.TypeError

			assert.Equal(t, tt.wantType, errors.As(got, &typeErr))
		})
	}
}

// readWhole reads a flag file as the relay reads it as a whole: the strict read, then the validation.
func readWhole(data string) (flagspec.Flags, error) {
	flags, _, err := flagspec.UnmarshalFlags([]byte(data), flagspec.FormatYAML)
	if err != nil {
		return nil, fmt.Errorf("unmarshal flags: %w", err)
	}

	err = flagspec.ValidateFlags(flags)
	if err != nil {
		return nil, fmt.Errorf("validate flags: %w", err)
	}

	return flags, nil
}

// readByEntries reads a flag file by its entries, as ReadEntries does, with the total of the steps of the flags.
func readByEntries(t *testing.T, data string) (int, error) {
	t.Helper()

	tree, err := flagspec.ParseFlagsTree([]byte(data))
	require.NoError(t, err)

	entries, plain := tree.Entries()
	require.True(t, plain)

	_, steps, err := tree.ReadEntries(entries)

	total := 0
	for _, step := range steps {
		total += step
	}

	if err != nil {
		return total, fmt.Errorf("read entries: %w", err)
	}

	return total, nil
}

// ReadEntries refuses what the read of the whole file refuses, and gives the flags that it gives.
func TestFlagsTree_ReadEntries(t *testing.T) {
	t.Parallel()

	const good = "variations: {v: 1}\ndefaultRule: {variation: v}\n"

	tests := []struct {
		name string
		data string
	}{
		{name: "one flag", data: "a:\n  " + strings.ReplaceAll(strings.TrimSpace(good), "\n", "\n  ") + "\n"},
		{
			name: "two flags",
			data: "a: {variations: {v: 1}, defaultRule: {variation: v}}\nb: {variations: {w: 2}, defaultRule: {variation: w}}\n",
		},
		{name: "a null flag", data: "a:\n"},
		{name: "a flag that is not a mapping", data: "a: 5\n"},
		{name: "a flag that is a list", data: "a: [1, 2]\n"},
		{name: "no variations", data: "a: {defaultRule: {variation: v}}\n"},
		{name: "an unknown field", data: "a: {variations: {v: 1}, defaultRule: {variation: v}, note: x}\n"},
		{name: "a wrong type", data: "a: {variations: {v: 1}, defaultRule: {variation: v}, disable: [1]}\n"},
		{
			name: "a time that is not a time",
			data: "a: {variations: {v: 1}, defaultRule: {variation: v}, scheduledRollout: [{date: now}]}\n",
		},
		{
			name: "a time",
			data: "a: {variations: {v: 1}, defaultRule: {variation: v}, scheduledRollout: [{date: 2025-06-15T12:00:00Z}]}\n",
		},
		{
			name: "an anchored time",
			data: "a: {variations: {v: 1}, defaultRule: {variation: v}, scheduledRollout: [{date: &t 2025-06-15T12:00:00Z}]}\n",
		},
		{name: "a second document", data: "a: {variations: {v: 1}, defaultRule: {variation: v}}\n---\nb: 1\n"},
		{name: "a flag with an empty name", data: "\"\": {variations: {v: 1}, defaultRule: {variation: v}}\n"},
		{
			name: "a member list with a number",
			data: "a: {variations: {v: 1}, defaultRule: {variation: v}, tags: [1], " +
				"targeting: [{query: 'a == 1', variation: v}]}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want, wantErr := readWhole(tt.data)
			tree, err := flagspec.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			entries, plain := tree.Entries()
			require.True(t, plain)

			got, steps, err := tree.ReadEntries(entries)

			if wantErr != nil {
				require.Error(t, err, "the whole file read refuses it")
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, want, got)
			assert.Len(t, steps, len(entries))
		})
	}
}

// ReadEntries counts the steps of a flag as the check of the whole file counts them and reads at the depth that the
// whole file read allows: a reader that adds the steps of the flags (one more for the top level) refuses a file exactly
// where the whole file read does, or sooner.
func TestFlagsTree_ReadEntries_Limits(t *testing.T) {
	t.Parallel()

	flagWith := func(variation string) string {
		return "a:\n  variations: {v: " + variation + "}\n  defaultRule: {variation: v}\n"
	}

	tests := []struct {
		name         string
		data         string
		wantAccepted bool // the read of the whole file accepts it
		wantEntries  bool // ReadEntries accepts it
		wantExceeded bool // the steps of the flags, and one for the top level, reach the limit of a file
	}{
		{
			name:         "a deep value, allowed",
			data:         flagWith(strings.Repeat("[", 198) + strings.Repeat("]", 198)),
			wantAccepted: true, wantEntries: true,
		},
		{name: "a deep value, too deep", data: flagWith(strings.Repeat("[", 199) + strings.Repeat("]", 199))},
		{
			name:         "a long list, far below the limit",
			data:         flagWith("[" + strings.Repeat("0,", 999_000) + "0]"),
			wantAccepted: true, wantEntries: true,
		},
		{
			// the limit of the whole file is 1,000,000 steps; the reader that adds the steps of the flags treats the
			// limit itself as reached: it is conservative by one step
			name:         "a long list, at the limit",
			data:         flagWith("[" + strings.Repeat("0,", 999_993) + "0]"),
			wantAccepted: true, wantEntries: true, wantExceeded: true,
		},
		{
			name:        "a long list, just above the limit",
			data:        flagWith("[" + strings.Repeat("0,", 999_994) + "0]"),
			wantEntries: true, wantExceeded: true,
		},
		{
			name: "a long list, far above the limit",
			data: flagWith("[" + strings.Repeat("0,", 1_001_000) + "0]"), wantExceeded: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, wholeErr := readWhole(tt.data)
			total, entriesErr := readByEntries(t, tt.data)

			assert.Equal(t, tt.wantAccepted, wholeErr == nil, "the whole read: %v", wholeErr)
			assert.Equal(t, tt.wantEntries, entriesErr == nil, "the read by entries: %v", entriesErr)

			if tt.wantEntries {
				// one more for the top level of the file
				assert.Equal(t, tt.wantExceeded, flagspec.StepsExceeded(total+1))
			}
		})
	}
}

// FuzzFlagsTree_ReadEntries holds ReadEntries to the read of the whole file: whatever text it accepts, the whole read
// accepts, with the same flags.
func FuzzFlagsTree_ReadEntries(f *testing.F) {
	for _, seed := range []string{
		"a: {variations: {v: 1}, defaultRule: {variation: v}}\n",
		"a: {variations: {v: 1}, defaultRule: {variation: v}, scheduledRollout: [{date: 2025-06-15T12:00:00Z}]}\n",
		"a: {variations: {v: [1, [2]]}, defaultRule: {variation: v}, note: x}\nb:\n",
		"a: 5\n",
		"a: {variations: {v: 1}}\n---\nb: 1\n",
		"\"\": {variations: {v: 1}, defaultRule: {variation: v}}\n",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data string) {
		tree, err := flagspec.ParseFlagsTree([]byte(data))
		if err != nil {
			return
		}

		entries, plain := tree.Entries()
		if !plain {
			return
		}

		got, steps, err := tree.ReadEntries(entries)
		if err != nil {
			return
		}

		// the limit of the size of a file is for the caller, who adds the steps of the flags
		total := 1
		for _, step := range steps {
			total += step
		}

		if flagspec.StepsExceeded(total) {
			return
		}

		want, wantErr := readWhole(data)
		require.NoError(t, wantErr, "ReadEntries accepts what the whole read refuses")
		require.Equal(t, want, got)
	})
}

// TestFlagsTree_Checked holds the check that ReadEntries remembers to the one of CheckEntry on a tree that nobody read:
// the same unknown fields and steps for every flag. Only the entries of a read that passed are remembered, and only for
// the text that was read.
func TestFlagsTree_Checked(t *testing.T) {
	t.Parallel()

	const good = "variations: {v: 1, w: 2}\n  defaultRule: {variation: v}\n"

	tests := []struct {
		name string
		data string
		// remembered tells whether the read of the whole file passes, so that its checks are remembered
		remembered bool
	}{
		{
			name:       "no unknown field",
			data:       "a:\n  " + good,
			remembered: true,
		},
		{
			name:       "unknown fields in two flags",
			data:       "b:\n  extra: 1\n  " + good + "a:\n  other: {x: [1]}\n  " + good,
			remembered: true,
		},
		{
			name:       "a time in a step",
			data:       "a:\n  " + good + "  scheduledRollout:\n    - {date: \"2030-01-01T12:00:00Z\", variations: {v: 3}}\n",
			remembered: true,
		},
		{name: "a flag that the read refuses", data: "a:\n  disable: [1]\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fresh, err := flagspec.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			read, err := flagspec.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			wantEntries, plain := fresh.Entries()
			require.True(t, plain)

			entries, _ := read.Entries()
			_, _, readErr := read.ReadEntries(entries)

			for i := range entries {
				got, ok := read.Checked(&entries[i])
				assert.Equal(t, tt.remembered, ok)
				assert.Equal(t, readErr == nil, ok)

				if !ok {
					continue
				}

				want, checkErr := fresh.CheckEntry(&wantEntries[i])
				require.NoError(t, checkErr)
				assert.Equal(t, want, got, "the check of %s", entries[i].Name)
			}

			// a tree that was not read is not answered
			for i := range wantEntries {
				_, ok := fresh.Checked(&wantEntries[i])
				assert.False(t, ok, "a tree that was not read")
			}
		})
	}
}

// TestFlagsTree_Checked_OtherText holds that the memory of a read answers for the text that was read and for no other:
// an entry of the same name with another digest, or the text of another tree, is not answered.
func TestFlagsTree_Checked_OtherText(t *testing.T) {
	t.Parallel()

	const body = "  variations: {v: 1, w: 2}\n  defaultRule: {variation: v}\n"

	read, err := flagspec.ParseFlagsTree([]byte("a:\n" + body))
	require.NoError(t, err)

	entries, plain := read.Entries()
	require.True(t, plain)

	_, _, err = read.ReadEntries(entries)
	require.NoError(t, err)

	_, ok := read.Checked(&entries[0])
	require.True(t, ok)

	changed, err := flagspec.ParseFlagsTree([]byte("a:\n" + body + "  extra: 1\n"))
	require.NoError(t, err)

	other, plain := changed.Entries()
	require.True(t, plain)
	require.Equal(t, entries[0].Name, other[0].Name)
	require.NotEqual(t, entries[0].Digest, other[0].Digest)

	_, ok = read.Checked(&other[0])
	assert.False(t, ok, "the same name with another text")

	moved := entries[0]
	moved.Digest[0]++

	_, ok = read.Checked(&moved)
	assert.False(t, ok, "the same name with another digest")

	renamed := entries[0]
	renamed.Name = "b"

	_, ok = read.Checked(&renamed)
	assert.False(t, ok, "another name")
}

// TestFlagsTree_Checked_NotPlain holds that a file that is not a plain mapping of flags (a name twice, a second
// document) gives no entries to read, so nothing is remembered and the answer for any entry is false.
func TestFlagsTree_Checked_NotPlain(t *testing.T) {
	t.Parallel()

	const body = "  variations: {v: 1, w: 2}\n  defaultRule: {variation: v}\n"

	tests := []struct {
		name string
		data string
		// plain tells whether the file lists entries
		plain bool
	}{
		{name: "a name twice", data: "a:\n" + body + "a:\n" + body},
		{name: "a second document", data: "a:\n" + body + "---\nb:\n" + body, plain: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tree, err := flagspec.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			entries, plain := tree.Entries()
			require.Equal(t, tt.plain, plain)

			_, _, err = tree.ReadEntries(entries)
			if tt.plain {
				require.Error(t, err, "a file with a second document is refused")
			}

			for i := range entries {
				_, ok := tree.Checked(&entries[i])
				assert.False(t, ok)
			}

			_, ok := tree.Checked(&flagspec.FlagEntry{Name: "a"})
			assert.False(t, ok)
		})
	}
}

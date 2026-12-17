package shared_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

// oldPipeline is what the redis and postgres retrievers did to each document before: a lenient tree, written out.
func oldPipeline(raw string, objectOnly bool) ([]byte, error) {
	var (
		tree any
		err  error
	)

	if objectOnly {
		var object map[string]any

		err = jsonv2.Unmarshal([]byte(raw), &object, jsonkit.Lenient())
		tree = object
	} else {
		err = jsonv2.Unmarshal([]byte(raw), &tree, jsonkit.Lenient())
	}

	if err != nil {
		return nil, fmt.Errorf("old pipeline: %w", err)
	}

	out, err := jsonv2.Marshal(tree, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("old pipeline: %w", err)
	}

	return out, nil
}

func scalars() []string {
	return []string{
		"null", "true", "false", "0", "-0", "1", "-12", "1.0", "1e3", "1E-2", "0.5", "123456789012345",
		"1234567890123456", "12345678901234567890", "-9007199254740993", `"a"`, `""`, `"<&>"`, `"line\nbreak"`,
		// escapes are written with a backslash on purpose: the decoders must read them the same
		"\"\\u0041\"", "\"caf\\u00e9\"", "\"\\ud83d\\ude00\"", "\"\\ud800\"", "\"\xff\"", "\"\u00e9\"",
	}
}

func names() []string {
	return []string{"a", "b", "A", "key", "k\u00e9y", "\\u0061", "variations", "defaultRule", ""}
}

func generate(rng *rand.Rand, depth int) string {
	switch pick := rng.IntN(10); {
	case depth > 3 || pick < 4:
		return scalars()[rng.IntN(len(scalars()))]
	case pick < 6:
		items := make([]string, rng.IntN(4))
		for i := range items {
			items[i] = generate(rng, depth+1)
		}

		return "[" + strings.Join(items, ", ") + "]"
	default:
		members := make([]string, rng.IntN(5))
		for i := range members {
			members[i] = `"` + names()[rng.IntN(len(names()))] + `":` + generate(rng, depth+1)
		}

		return " {" + strings.Join(members, ",") + "} "
	}
}

func damage(rng *rand.Rand, doc string) string {
	switch rng.IntN(12) {
	case 0:
		return doc + " x"
	case 1:
		return doc + doc
	case 2:
		if len(doc) > 1 {
			return doc[:len(doc)-1]
		}
	case 3:
		return ""
	}

	return doc
}

// The bytes handed on decode to the tree that the old pipeline produced, and a document the old one refused is refused.
func TestFlagDocument_SameTreeAsTheOldPipeline(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(609, 4))
	forwarded := 0

	for range 5000 {
		doc := damage(rng, generate(rng, 0))
		objectOnly := rng.IntN(2) == 0

		wantBytes, wantErr := oldPipeline(doc, objectOnly)
		got, gotErr := shared.FlagDocument([]byte(doc), objectOnly)

		if wantErr != nil {
			require.Error(t, gotErr, "a document that was refused must be refused: %q", doc)

			continue
		}

		require.NoError(t, gotErr, "a document that was accepted must be accepted: %q", doc)

		var want, have any

		require.NoError(t, jsonv2.Unmarshal(wantBytes, &want, jsonkit.Lenient()))
		require.NoError(t, jsonv2.Unmarshal(got, &have, jsonkit.Lenient()), "%q gave %q", doc, got)
		assert.Equal(t, want, have, "document %q", doc)

		if string(got) == string(wantBytes) {
			forwarded++
		}
	}

	assert.Positive(t, forwarded, "most documents come out as the old pipeline wrote them")
}

func TestFlagDocument_Forwarding(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		doc  string
		same bool
	}{
		{name: "plain object in canonical form", doc: `{"on":true,"variations":{"a":1,"b":"x"}}`, same: true},
		{name: "float is rewritten", doc: `{"a":1.0}`},
		{name: "exponent is rewritten", doc: `{"a":1e3}`},
		{name: "big integer is rewritten", doc: `{"a":12345678901234567890}`},
		{name: "duplicate name is merged", doc: `{"a":{"x":1},"a":{"y":2}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := shared.FlagDocument([]byte(tt.doc), true)
			require.NoError(t, err)
			assert.Equal(t, tt.same, string(got) == tt.doc, "%s", got)
		})
	}
}

// shuffled writes the document that tree holds with the members of every object in random order, a random blank and
// either the literal or the escaped form of the characters in its strings.
func shuffled(rng *rand.Rand, tree any) string {
	blank := func() string { return []string{"", " ", "\n  ", "\t"}[rng.IntN(4)] }

	switch node := tree.(type) {
	case map[string]any:
		keys := make([]string, 0, len(node))
		for k := range node {
			keys = append(keys, k)
		}

		rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })

		parts := make([]string, len(keys))
		for i, k := range keys {
			parts[i] = blank() + spell(rng, k) + blank() + ":" + blank() + shuffled(rng, node[k])
		}

		return "{" + strings.Join(parts, ",") + blank() + "}"
	case []any:
		parts := make([]string, len(node))
		for i, item := range node {
			parts[i] = blank() + shuffled(rng, item)
		}

		return "[" + strings.Join(parts, ",") + blank() + "]"
	case string:
		return spell(rng, node)
	default:
		out, err := jsonv2.Marshal(node, jsonkit.Wire())
		if err != nil {
			panic(err)
		}

		return string(out)
	}
}

// spell writes s as a JSON string, each non-ASCII or slash character at random as itself or as an escape.
func spell(rng *rand.Rand, text string) string {
	out := []byte{'"'}

	for _, r := range text {
		switch {
		case r == '"' || r == '\\':
			out = append(out, '\\')
			out = utf8.AppendRune(out, r)
		case r < ' ':
			out = fmt.Appendf(out, "\\u%04x", r)
		case rng.IntN(2) == 0 && r < 0x10000:
			out = fmt.Appendf(out, "\\u%04x", r)
		case r == '/' && rng.IntN(2) == 0:
			out = append(out, '\\', '/')
		default:
			out = utf8.AppendRune(out, r)
		}
	}

	return string(append(out, '"'))
}

// Documents that differ only in the order of members, blanks or the spelling of characters give the same bytes, and
// the flags decoded from them are the flags of the old pipeline.
func TestFlagDocument_LayoutIndependent(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(616, 2))
	checked := 0

	for range 2000 {
		doc := generate(rng, 0)

		var tree any

		if jsonv2.Unmarshal([]byte(doc), &tree, jsonkit.Lenient()) != nil {
			continue
		}

		if _, ok := tree.(map[string]any); !ok {
			continue
		}

		wantTree, err := oldPipeline(doc, true)
		if err != nil {
			continue
		}

		var want any

		require.NoError(t, jsonv2.Unmarshal(wantTree, &want, jsonkit.Lenient()))

		var first []byte

		for range 3 {
			variant := shuffled(rng, tree)

			got, docErr := shared.FlagDocument([]byte(variant), true)
			require.NoError(t, docErr, "%q", variant)

			if first == nil {
				first = slices.Clone(got)
			}

			assert.Equal(t, string(first), string(got), "variant %q of %q", variant, doc)

			var have any

			require.NoError(t, jsonv2.Unmarshal(got, &have, jsonkit.Lenient()))
			assert.Equal(t, want, have, "variant %q of %q", variant, doc)
		}

		checked++
	}

	assert.Greater(t, checked, 200)
}

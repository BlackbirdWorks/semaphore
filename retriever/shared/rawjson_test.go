package shared_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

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

		if string(got) == doc {
			forwarded++
		}
	}

	assert.Positive(t, forwarded, "plain documents are forwarded as they are")
}

func TestFlagDocument_Forwarding(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		doc  string
		same bool
	}{
		{name: "plain object", doc: `{"variations":{"a":1,"b":"x"},"on":true}`, same: true},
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

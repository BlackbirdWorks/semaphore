package parser_test

import (
	"embed"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var corpusFixtures embed.FS

// corpusAttr finds the attribute paths of a query: the word that comes before an operator.
var corpusAttr = regexp.MustCompile(
	`([A-Za-z][A-Za-z0-9_:\-]*(?:\.[A-Za-z][A-Za-z0-9_:\-]*)*)\s+` +
		`(?:pr|eq|ne|gt|lt|ge|le|co|sw|ew|in|EQ|NE|GT|LT|GE|LE|CO|SW|EW|IN|==|!=|>=|<=|>|<)\b?`)

// corpusValues are the values that the attributes of a corpus context take: every type that an operator reads, a value
// that has an upper-case letter, versions that semver accepts and ones that it does not.
func corpusValues() []any {
	return []any{
		nil, 5, int64(7), 1.5, "Hello", "hello", "", true, false, "1.2.3", "v1.2.3-beta.1+b", "2.0.0-rc.1", "x",
		[]string{"a"}, 100000, -3, "user-1", "fr", "FR", "1.2.3-a.b.c.d.e", "01.2.3", "1.2.3-beta.01",
	}
}

func corpusSet(target map[string]any, path string, value any) {
	parts := strings.Split(path, ".")
	current := target

	for i, part := range parts {
		if i == len(parts)-1 {
			current[part] = value

			return
		}

		next, ok := current[part].(map[string]any)
		if !ok {
			next = map[string]any{}
			current[part] = next
		}

		current = next
	}
}

// corpusContexts returns the contexts a query is evaluated against: none, an empty one, one for each value in which
// every attribute of the query has that value, and some in which the attributes have different values.
func corpusContexts(query string) []map[string]any {
	set := map[string]bool{}
	for _, m := range corpusAttr.FindAllStringSubmatch(query, -1) {
		set[m[1]] = true
	}

	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}

	slices.Sort(names)

	values := corpusValues()
	contexts := make([]map[string]any, 0, len(values)+10)
	contexts = append(contexts, map[string]any{}, nil)

	for _, v := range values {
		ctx := map[string]any{}
		for _, name := range names {
			corpusSet(ctx, name, v)
		}

		contexts = append(contexts, ctx)
	}

	for shift := range 8 {
		ctx := map[string]any{}
		for i, name := range names {
			corpusSet(ctx, name, values[(i*3+shift)%len(values)])
		}

		contexts = append(contexts, ctx)
	}

	return contexts
}

// TestEvaluator_Process_Corpus is the differential test of the evaluator: every query of the corpus (the queries of
// the fixtures, the documentation and the tests of the repository that compile) gives, on each context, the result,
// the error and the debug error of the reference evaluator, which walks the parse tree. The corpus was also run
// against the evaluator before the debug error was built when asked for: the output was identical.
func TestEvaluator_Process_Corpus(t *testing.T) {
	t.Parallel()

	queries := strings.Split(strings.TrimSpace(fixture.ReadString(t, corpusFixtures, "queries.txt")), "\n")

	require.GreaterOrEqual(t, len(queries), 400, "the corpus is not read")

	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			t.Parallel()

			assertAgreesWithVisitor(t, query, corpusContexts(query), false)
		})
	}
}

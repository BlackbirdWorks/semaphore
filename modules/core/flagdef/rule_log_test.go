package flagdef_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// lockedLog is a log sink that is safe for the goroutines of the evaluation.
type lockedLog struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, err := l.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("log buffer: %w", err)
	}

	return n, nil
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

// A rule that cannot be evaluated is logged without its query text and without the evaluation context: both are
// content of the operator or of the user. The line names the kind of the failure, the flag, the rule and the
// size of the query.
func TestRule_Evaluate_LogsNoQueryTextAndNoContext(t *testing.T) {
	t.Parallel()

	secretAttr := testsecret.Decode("dXNlci1zZWNyZXQtdmFsdWUtMzEzMzc=")

	secretQuery := testsecret.Decode("dG9wc2VjcmV0YXR0cg==")

	tests := []struct {
		name      string
		query     string
		attrValue any
		wantLog   string
		wantExtra string
	}{
		{
			name: "a nikunjy query that does not parse", query: secretQuery + " eq (",
			attrValue: secretAttr, wantLog: "error while parsing the nikunjy query",
			wantExtra: `"query":{"flag":"flag-under-test","rule":"r","bytes":`,
		},
		{
			name:      "a jsonlogic query over a context that cannot be encoded",
			query:     `{"==": [{"var": "` + secretQuery + `"}, 1]}`,
			attrValue: func() string { return secretAttr }, wantLog: "marshalling the context for the jsonlogic query",
			wantExtra: `"flag":"flag-under-test"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &lockedLog{}
			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))
			rule := flagdef.Rule{Name: new("r"), Query: new(tt.query), VariationResult: new("on")}
			user := ffcontext.NewEvaluationContextBuilder("u").AddCustom("secret", tt.attrValue).Build()

			_, err := rule.Evaluate(svc, "u", atFixedNow(user), "flag-under-test", false)
			testhelpers.LogError(t, err)

			assert.Contains(t, logs.String(), tt.wantLog)
			assert.Contains(t, logs.String(), tt.wantExtra)
			assert.NotContains(t, logs.String(), "sha256", "no digest of the query")
			assert.NotContains(t, logs.String(), secretQuery, "the query text is not logged")
			assert.NotContains(t, logs.String(), secretAttr, "the evaluation context is not logged")
			assert.NotContains(t, logs.String(), "mapCtx")
		})
	}
}

package ffclient_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ffclient "github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const undefinedSegmentFlags = `
flag:
  variations:
    on: true
    off: false
  targeting:
    - name: beta
      query: 'targetingKey in segment("beta")'
      variation: on
  defaultRule:
    variation: off
`

// textRetriever serves a fixed flag file.
type textRetriever struct{ text string }

func (r textRetriever) Retrieve(context.Context) ([]byte, error) { return []byte(r.text), nil }

// TestNew_Logger: the library writes to the logger of the configuration, and nowhere else: the client itself, and
// the evaluation service it builds (a rule that names a segment the catalog lacks is reported there). Without a
// logger it logs nothing and works.
func TestNew_Logger(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		wantStarted        int
		noLogger           bool
		wantSegmentWarning bool
	}{
		{name: "the logger of the configuration", wantStarted: 1, wantSegmentWarning: true},
		{name: "no logger", noLogger: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			catalog, err := segment.NewCatalog(segment.Definition{Name: "gamma", Type: segment.TypeFile})
			require.NoError(t, err)

			cfg := &ffclient.Config{
				Segments:        catalog,
				PollingInterval: time.Hour,
				Retriever:       textRetriever{text: undefinedSegmentFlags},
			}

			if !tt.noLogger {
				cfg.LeveledLogger = logger
			}

			client, err := ffclient.New(cfg)
			require.NoError(t, err)

			t.Cleanup(client.Close)

			got, err := client.BoolVariation("flag", ffcontext.NewEvaluationContext("user"), false)
			require.NoError(t, err)
			assert.False(t, got)

			assert.Equal(t, tt.wantStarted, logs.FilterMessage("Semaphore is initialized").Len())
			assert.Equal(
				t,
				tt.wantSegmentWarning,
				logs.FilterMessage("the rule uses a segment that is not defined: it matches nobody").Len() > 0,
				"%v",
				logs.All(),
			)
		})
	}
}

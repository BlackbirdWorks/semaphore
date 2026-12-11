package semaphore_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// The Content-Type of an answer of all flags is one preset slice that every answer shares. A step after the handler
// that sets or adds a value to the header of its own answer (what a middleware does) must not show in another answer,
// and the answers of concurrent requests are all application/json. The slice that an answer holds before the later step
// has capacity one, so that an Add of a later step copies it instead of writing into the one that the answers share:
// that is asserted without the race detector, which also reports such a write (CI always runs with -race).
func Test_all_flag_Handler_ContentTypeIsSharedSafely(t *testing.T) {
	t.Parallel()

	const answers = 16

	body, err := os.ReadFile(testdataDir + "/all_flags/valid_request.json")
	require.NoError(t, err)

	tests := []struct {
		name     string
		touch    func(header http.Header)
		wantType []string
	}{
		{name: "untouched", touch: func(http.Header) {}, wantType: []string{protocol.MIMEApplicationJSON}},
		{
			name:     "a value added by a later step",
			touch:    func(header http.Header) { header.Add(protocol.HeaderContentType, "x/y") },
			wantType: []string{protocol.MIMEApplicationJSON, "x/y"},
		},
		{
			name:     "the value set again by a later step",
			touch:    func(header http.Header) { header.Set(protocol.HeaderContentType, "x/y") },
			wantType: []string{"x/y"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := mock.LogExporter(mock.FileConfig(testdataDir + configFlagsYaml))
			ctrl := controller.NewAllFlags(mock.NewDefault(t, &cfg), &metric.Metrics{})

			var wg sync.WaitGroup

			got := make([][]string, answers)
			plain := make([][]string, answers)
			shared := make([][]string, answers)
			errs := make([]error, answers)

			for i := range answers {
				wg.Go(func() {
					rec := httptest.NewRecorder()
					req := httptest.NewRequestWithContext(
						t.Context(), http.MethodPost, "/v1/allflags", strings.NewReader(string(body)),
					)
					req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

					errs[i] = ctrl.Handler(rec, req)

					shared[i] = rec.Header()[protocol.HeaderContentType]
					plain[i] = append([]string(nil), rec.Header().Values(protocol.HeaderContentType)...)

					// the later step changes the header of its own answer only
					if i%2 == 0 {
						tt.touch(rec.Header())
					}

					got[i] = rec.Header().Values(protocol.HeaderContentType)
				})
			}

			wg.Wait()

			for i := range answers {
				require.NoError(t, errs[i], "answer %d", i)
				assert.Equal(t, []string{protocol.MIMEApplicationJSON}, plain[i], "answer %d as written", i)
				assert.Equal(t, 1, cap(shared[i]), "answer %d: the preset slice has no room to append into", i)
				assert.Equal(t, []string{protocol.MIMEApplicationJSON}, shared[i][:cap(shared[i])],
					"answer %d: the preset slice is as it was after every later step", i)

				if i%2 == 0 {
					assert.Equal(t, tt.wantType, got[i], "answer %d after the later step", i)

					continue
				}

				assert.Equal(t, []string{protocol.MIMEApplicationJSON}, got[i], "answer %d is not changed", i)
			}
		})
	}
}

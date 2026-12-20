package semaphore_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/failwriter"
)

// A body write that fails after the status was sent ends the response: no second status behind the first.
func Test_all_flag_Handler_WriteFailureAfterTheHeader(t *testing.T) {
	t.Parallel()

	cfg := relaymock.LogFileConfig(configFlagsLocation)
	ctrl := semaphore.NewAllFlags(relaymock.NewDefault(t, &cfg), &metric.Metrics{})

	body, err := os.ReadFile(testdataDir + "/all_flags/valid_request.json")
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags", strings.NewReader(string(body)))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	w := failwriter.New()
	helper.Handle(ctrl.Handler, false).ServeHTTP(w, req)

	assert.Equal(t, []int{http.StatusOK}, w.Statuses, "one status was written")
	assert.Empty(t, w.Body.String(), "no error body behind the failed response")
}

package microsoftteamsnotifier_test

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/microsoftteamsnotifier"
)

type okTransport struct{}

func (okTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK, Status: "200 OK", Header: http.Header{}, Request: req,
		Body: io.NopCloser(strings.NewReader("1")),
	}, nil
}

// Notifications sent at the same time create the Teams client once: under -race the first calls read and write the
// client of the notifier, which fails without a lock.
func TestNotifier_Notify_Concurrent(t *testing.T) {
	t.Parallel()

	teams := &microsoftteamsnotifier.Notifier{
		MicrosoftTeamsWebhookURL: "https://example.webhook.office.com/hook",
		HTTPClient:               &http.Client{Transport: okTransport{}},
	}
	diff := notifier.DiffCache{Added: map[string]flagdef.Flag{"flag": &flagdef.InternalFlag{}}}

	var wg sync.WaitGroup

	errs := make(chan error, 8)

	for range 8 {
		wg.Go(func() { errs <- teams.Notify(t.Context(), diff) })
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
}

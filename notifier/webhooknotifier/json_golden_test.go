package webhooknotifier_test

import (
	"embed"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

//go:embed testdata/fixtures
var goldenFS embed.FS

func goldenFlag(variations map[string]*any, version string) *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Rules: &[]flagdef.Rule{{
			Name: new("rule<1>&"), Query: new("key eq \"a&b\""),
			Percentages: &map[string]float64{"b": 5.5, "a": 94.5},
		}},
		Variations:  &variations,
		DefaultRule: &flagdef.Rule{Name: new("def"), VariationResult: new("a")},
		TrackEvents: new(true),
		Disable:     new(false),
		Version:     &version,
		Metadata:    &map[string]any{"z": 1, "a": "<x>", "big": 12345678901234567890.0, "list": []any{}},
	}
}

// The body that the notifier sends is a wire format (a signed webhook hashes it): its bytes are pinned.
func TestNotifier_Notify_Golden(t *testing.T) {
	t.Parallel()

	diff := notifier.DiffCache{
		Added: map[string]flagdef.Flag{
			"added-b": goldenFlag(map[string]*any{"a": new(any("x<y>")), "b": new(any(nil))}, "1.1"),
			"added-a": &flagdef.InternalFlag{},
		},
		Deleted: map[string]flagdef.Flag{
			"deleted": goldenFlag(map[string]*any{"a": new(any(1.0)), "b": new(any(2))}, ""),
		},
		Updated: map[string]notifier.DiffUpdated{
			"updated": {
				Before: goldenFlag(map[string]*any{"a": new(any(true))}, "1"),
				After:  goldenFlag(map[string]*any{"a": new(any(false))}, "2"),
			},
		},
	}

	sink := httpsink.New(t, http.StatusOK)

	hook := webhooknotifier.Notifier{
		HTTPClient:  testclient.New(t),
		EndpointURL: sink.URL,
		Secret:      testsecret.Decode("czNjcmV0"),
		Meta:        map[string]string{metaHostnameKey: "h<1>", "a": "b"},
	}

	require.NoError(t, hook.Notify(t.Context(), diff))

	reqs := sink.Requests()
	require.Len(t, reqs, 1)

	hostname := testHostname
	body := strings.ReplaceAll(reqs[0].Body, hostname, "{{hostname}}")

	fixture.Assert(t, goldenFS, "json_golden/body.json", body)
	fixture.Assert(t, goldenFS, "json_golden/signature.txt", reqs[0].Header.Get("X-Hub-Signature-256"))
}

// testHostname is the machine name that the notifiers under test are given.
const testHostname = "test-host"

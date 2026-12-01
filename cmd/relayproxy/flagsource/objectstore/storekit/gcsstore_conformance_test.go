package storekit_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

func TestConformance_GCSStore(t *testing.T) {
	t.Parallel()

	for _, prefix := range []string{"", "tenant/a"} {
		name := nameGCS
		if prefix != "" {
			name = "gcs-prefix"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			report := storetest.Run(t, name, cloudWaivers(), gcsFixtureOf(prefix))

			assert.Equal(
				t,
				map[string]string{caseContentAddressedName: "content-addressed-etag: " + reasonCloudETag},
				report.Unsupported,
			)
			assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
		})
	}
}

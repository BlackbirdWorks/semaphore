package manifestreader_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/manifestreader/readertest"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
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
			assert.ElementsMatch(t, ranCases(report.Unsupported), report.Ran)
		})
	}
}

func TestReaderConformance_GCSStore(t *testing.T) {
	t.Parallel()

	readertest.Run(t, nameGCS, gcsFixtureOf(""))
}

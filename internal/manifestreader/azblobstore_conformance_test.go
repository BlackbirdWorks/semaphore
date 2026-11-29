package manifestreader_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/manifestreader/readertest"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
)

func TestConformance_AzureStore(t *testing.T) {
	t.Parallel()

	for _, prefix := range []string{"", "tenant/a"} {
		name := nameAzure
		if prefix != "" {
			name = "azure-prefix"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			report := storetest.Run(t, name, cloudWaivers(), azFixtureOf(prefix))

			assert.Equal(
				t,
				map[string]string{caseContentAddressedName: "content-addressed-etag: " + reasonCloudETag},
				report.Unsupported,
			)
			assert.ElementsMatch(t, ranCases(report.Unsupported), report.Ran)
		})
	}
}

func TestReaderConformance_AzureStore(t *testing.T) {
	t.Parallel()

	readertest.Run(t, nameAzure, azFixtureOf(""))
}

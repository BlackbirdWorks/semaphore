package azurestore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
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

			report := storetest.Run(t, name, storetest.CloudWaivers(), azFixtureOf(prefix))

			assert.Equal(
				t,
				map[string]string{
					storetest.CaseContentAddressedETag: "content-addressed-etag: " + storetest.ReasonCloudETag,
				},
				report.Unsupported,
			)
			assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
		})
	}
}

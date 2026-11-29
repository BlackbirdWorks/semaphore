package manifestreader_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/internal/manifestreader/readertest"
)

func TestReaderConformance_Fake(t *testing.T) {
	t.Parallel()

	readertest.Run(t, "fake", fakeFixture)
}

func TestReaderConformance_FileStore(t *testing.T) {
	t.Parallel()

	readertest.Run(t, "file", fileFixture)
}

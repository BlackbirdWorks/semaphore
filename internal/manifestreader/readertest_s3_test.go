//go:build docker

package manifestreader_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/internal/manifestreader/readertest"
)

func TestReaderConformance_S3Store(t *testing.T) {
	t.Parallel()

	readertest.Run(t, "s3", s3Fixture)
}

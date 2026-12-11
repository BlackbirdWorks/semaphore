package kafkaexporter_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain fails the run when a goroutine of the exporter or of the sarama client is still running after the tests (a
// closed producer ends its goroutines in the background, so the check waits for them, bounded).
func TestMain(m *testing.M) {
	code := m.Run()

	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the exporter or of sarama",
		leakwait.Contains("/exporter/kafkaexporter.", "IBM/sarama")))
}

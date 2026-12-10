package segments_test

import (
	"context"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}

func instant(context.Context, time.Duration) error { return nil }

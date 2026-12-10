package testsecret_test

import (
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

func TestDecode(t *testing.T) {
	t.Parallel()

	want := "some value"
	encoded := base64.StdEncoding.EncodeToString([]byte(want))

	assert.Equal(t, want, testsecret.Decode(encoded))
	assert.Equal(t, want, testsecret.Value(t, encoded))
	assert.Empty(t, testsecret.Decode(""))
}

func TestDecodePanicsOnInvalidInput(t *testing.T) {
	t.Parallel()

	require.Panics(t, func() { testsecret.Decode("***") })
}

type failRecorder struct {
	testing.TB
}

func (failRecorder) Helper() {}

func (failRecorder) Errorf(string, ...any) {}

func (failRecorder) FailNow() { panic("fatal") }

func TestValueFailsTestOnInvalidInput(t *testing.T) {
	t.Parallel()

	require.PanicsWithValue(t, "fatal", func() { testsecret.Value(failRecorder{TB: t}, "***") })
}

package gorequirepkg

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func callReq(t *testing.T) {
	require.NoError(t, nil)
}

func wrapReq(t *testing.T) {
	callReq(t)
}

func callFatal(t *testing.T) {
	t.Fatal("boom")
}

func okHelper(t *testing.T) {}

func TestGoRequire(t *testing.T) {
	go func() { // want "goroutine calls testify require or testing fatal"
		require.NoError(t, nil)
	}()
	local := func() {
		require.NoError(t, nil)
	}
	go local()      // want "goroutine calls testify require or testing fatal"
	go wrapReq(t)   // want "goroutine calls testify require or testing fatal"
	go callFatal(t) // want "goroutine calls testify require or testing fatal"
	go okHelper(t)
	//idioms:allow gorequire: intentionally allowed in fixture
	go callReq(t)
}

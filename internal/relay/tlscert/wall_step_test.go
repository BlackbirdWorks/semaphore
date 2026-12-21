package tlscert_test

import (
	"crypto/tls"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/tlscert"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

// The interval between two looks at the certificate files is elapsed time: the system clock set back an hour while the
// interval passes does not delay the reload by an hour.
func TestStore_TLSConfig_IntervalIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		first, second := tlstest.NewPair(t, 1), tlstest.NewPair(t, 2)
		files := newMemFS(first)

		store, err := tlscert.New(tlscert.Config{CertFile: certName, KeyFile: keyName, ReadFile: files.ReadFile})
		require.NoError(t, err)

		files.set(certName, second.CertPEM)
		files.set(keyName, second.KeyPEM)
		control.StepWall(-time.Hour)
		control.StepElapsed(tlscert.DefaultInterval)

		cert, err := store.TLSConfig(tls.VersionTLS12).GetCertificate(&tls.ClientHelloInfo{})
		require.NoError(t, err)
		assert.Equal(t, int64(2), cert.Leaf.SerialNumber.Int64())
	})
}

// The wait before a failed renewal of a generated certificate is tried again is elapsed time: the system clock set back
// an hour while the wait passes does not delay the next try.
func TestNewSelfSigned_RetryIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		var (
			failures atomic.Int64
			renewals atomic.Int64
		)

		hosts := []string{extraHost}

		store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
			Hosts:        hosts,
			OnRenewError: func(error) { failures.Add(1) },
			OnRenew:      func(tlscert.Info) { renewals.Add(1) },
		})
		require.NoError(t, err)

		//nolint:errcheck // error ignored; test checks side effects or faults
		handshake := func() { _, _ = store.TLSConfig(tls.VersionTLS12).GetCertificate(&tls.ClientHelloInfo{}) }

		hosts[0] = "badé.example" // the generator can not build the certificate any more

		control.StepWall(tlscert.Validity - tlscert.RenewBefore + 2*time.Hour)
		handshake()
		require.Equal(t, int64(1), failures.Load())

		handshake()

		require.Equal(t, int64(1), failures.Load(), "no new try inside the wait")

		hosts[0] = extraHost

		control.StepWall(-time.Hour)
		control.StepElapsed(2 * time.Minute)
		handshake()

		assert.Equal(t, int64(1), renewals.Load(), "tried again once the wait has passed")
	})
}

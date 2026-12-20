package mongostore_test

import (
	"context"
	"fmt"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"net"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

// The password of the tests is planted in the URI: no output of the store may hold it, nor the user.
const (
	plantedUser = "planted-user-8a1c"
)

// TestMongoStore_Security reads the real output of the store (errors, logs, spans and every verb of the store and
// of its setting) after the reads that can fail, and looks for the password, the user and the server address in it.
func TestMongoStore_Security(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		login string
		fault mongofake.Fault
	}{
		{name: "a read that works"},
		{name: "a server that refuses the command", fault: mongofake.FaultUnauthorized},
		{name: "a server that fails", fault: mongofake.FaultShutdown},
		{name: "a server that drops the connection", fault: mongofake.FaultDrop},
		{name: "a login that fails", login: "wrong-password"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				logger, logs := capturedLogger()

				srv := mongofake.NewInMemory(t)
				srv.Require(plantedUser, plantedPassword())
				srv.Set(database, collection, flagDoc(1, "a"), bson.D{{Key: fieldID, Value: 2}})

				password := plantedPassword()
				if tcase.login != "" {
					password = tcase.login
				}

				uri := plainURI(srv.Host(), plantedUser, password) + "&directConnection=true"
				cfg := &mongostore.Config{
					URI: storekit.NewSecret(uri), Database: database, Logger: logger, DialContext: srv.DialContext,
					Tracing: tracing.Providers{
						TracerProvider: nil,
						MeterProvider:  nil,
						Propagator:     nil,
					},
					Wait:        nil,
					Jitter:      nil,
					Client:      nil,
					CABundlePEM: nil,
					Timing: deltaset.Config{
						Elapsed:        nil,
						Mode:           0,
						Overlap:        0,
						BackstopEvery:  0,
						ReconcileEvery: 0,
						StaleGrace:     0,
					},
					RequestTimeout:      0,
					MinTLSVersion:       0,
					RequireAcknowledged: false,
					InsecureSkipVerify:  false,
				}

				store, err := mongostore.New(cfg)
				require.NoError(t, err)

				srv.Inject(tcase.fault)

				var out strings.Builder

				for range 2 {
					_, err = read(t.Context(), store, keyFlags, "")
					fmt.Fprintf(&out, "%v\n%+v\n%#v\n", err, err, err)
				}

				require.NoError(t, store.Close(context.Background()))

				for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
					fmt.Fprintf(&out, verb+"\n", store)
					fmt.Fprintf(&out, verb+"\n", cfg)
					fmt.Fprintf(&out, verb+"\n", cfg.URI)
				}

				out.WriteString(logs.String())

				text := out.String()

				for _, planted := range []string{plantedPassword(), plantedUser, "Pa55", srv.Host(), "authMechanism"} {
					assert.NotContains(t, text, planted)
				}
			})
		})
	}

	t.Run("a setting that cannot be used", func(t *testing.T) {
		t.Parallel()

		_, err := mongostore.New(&mongostore.Config{
			URI: storekit.NewSecret(
				"mongodb://" + plantedUser + ":" + plantedPassword() + "@h:1/?maxPoolSize=-1",
			),
			Database: database,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Wait:        nil,
			Logger:      nil,
			Jitter:      nil,
			DialContext: nil,
			Client:      nil,
			CABundlePEM: nil,
			Timing: deltaset.Config{
				Elapsed:        nil,
				Mode:           0,
				Overlap:        0,
				BackstopEvery:  0,
				ReconcileEvery: 0,
				StaleGrace:     0,
			},
			RequestTimeout:      0,
			MinTLSVersion:       0,
			RequireAcknowledged: false,
			InsecureSkipVerify:  false,
		})
		require.Error(t, err)
		assert.NotContains(t, err.Error(), plantedPassword())
		assert.NotContains(t, err.Error(), plantedUser)
	})

	t.Run("a server that is not there", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			const host = "198.51.100.1:27017"

			store := storeOn(
				t,
				"mongodb://"+urlUser(plantedUser, plantedPassword())+"@"+host+"/?directConnection=true",
				func(cfg *mongostore.Config) {
					cfg.RequestTimeout = failFast
					cfg.DialContext = func(context.Context, string, string) (net.Conn, error) {
						return nil, fmt.Errorf("dial %s: %w", host, net.ErrClosed)
					}
				},
			)

			_, err := read(t.Context(), store, keyFlags, "")
			require.Error(t, err)
			assert.NotContains(t, err.Error(), plantedPassword())
			assert.NotContains(t, err.Error(), host)
		})
	})
}

func plantedPassword() string {
	return testsecret.Decode("cGxhbnRlZC1QYTU1L3dvcmQtM2Q5Zg==")
}

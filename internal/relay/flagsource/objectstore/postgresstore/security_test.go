package postgresstore_test

import (
	"context"
	"fmt"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/cutoff"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// The password of the tests is planted in the URI: no output of the store may hold it, nor the user.
const (
	plantedUser = "planted-user-8a1c"
)

// TestPostgresStore_Security reads the real output of the store (errors, logs, spans and every verb of the store and of
// its setting) after the reads that can fail, and looks for the password, the user and the server address in it.
func TestPostgresStore_Security(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		login string
		fault pgfake.Fault
	}{
		{name: "a read that works"},
		{name: "a server that refuses the statement", fault: pgfake.FaultPermission},
		{name: "a server that fails", fault: pgfake.FaultShutdown},
		{name: "a server that drops the connection", fault: pgfake.FaultDrop},
		{name: "a login that fails", login: "wrong-password"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := capturedLogger()
			exporter, providers, _ := recorded()

			srv := pgfake.New(t)
			srv.Require(plantedUser, plantedPassword())
			srv.Set("", table, pgfake.JSON(flagA, "{}"), pgfake.JSON("broken", "[]"))

			password := plantedPassword()
			if tcase.login != "" {
				password = tcase.login
			}

			cfg := &postgresstore.Config{
				URI: storekit.NewSecret(srv.URI(plantedUser, password)), Logger: logger, Tracing: providers,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			}

			store, err := postgresstore.New(t.Context(), cfg)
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

			for _, planted := range []string{plantedPassword(), plantedUser, "Pa55", srv.Host(), "password authentication"} {
				assert.NotContains(t, text, planted)
			}

			// a span names the server it talked to: that is the one thing of the address that it carries
			for _, span := range spansOf(exporter) {
				for _, planted := range []string{plantedPassword(), plantedUser, "Pa55", "password authentication"} {
					assert.NotContains(t, everyText(span), planted)
				}
			}
		})
	}

	t.Run("a setting that cannot be used", func(t *testing.T) {
		t.Parallel()

		_, err := postgresstore.New(t.Context(), &postgresstore.Config{
			URI: storekit.NewSecret("postgres://" + plantedUser + ":" + plantedPassword() + "@h:1/db?sslmode=bogus"),
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Logger: nil,
			Client: nil,
			Columns: postgresstore.Columns{
				FlagName: "",
				Flagset:  "",
				Config:   "",
			},
			CABundlePEM: nil,
			Timing: deltaset.Config{
				Elapsed:        nil,
				Mode:           0,
				Overlap:        0,
				BackstopEvery:  0,
				ReconcileEvery: 0,
				StaleGrace:     0,
			},
			MinTLSVersion:  0,
			RequestTimeout: 0,
		})
		require.Error(t, err)
		assert.NotContains(t, err.Error(), plantedPassword())
		assert.NotContains(t, err.Error(), plantedUser)
	})

	t.Run("a server that is not there", func(t *testing.T) {
		t.Parallel()

		srv := pgfake.New(t)
		host := cutoff.Address(t)
		uri := strings.Replace(srv.URI(plantedUser, plantedPassword()), srv.Host(), host, 1)

		_, err := read(t.Context(), storeOn(t, uri, nil), keyFlags, "")
		require.Error(t, err)
		assert.NotContains(t, err.Error(), plantedPassword())
		assert.NotContains(t, err.Error(), plantedUser)
		assert.NotContains(t, err.Error(), host)
	})
}

func plantedPassword() string {
	return testsecret.Decode("cGxhbnRlZC1QYTU1L3dvcmQtM2Q5Zg==")
}

package relayapp_test

import (
	"encoding/json/v2"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

const (
	pgUser    = "relay"
	pgURIEnv  = "PG_URI"
	pgTable   = "flags"
	pgFlagKey = pgTable + ".json"
)

// newPGRemote is the flag store of a relay on a table of the fake PostgreSQL server, written as one row for each flag.
func newPGRemote(t *testing.T) *docRemote {
	t.Helper()

	srv := pgfake.New(t)
	srv.Require(pgUser, pgPassword())

	remote := &docRemote{
		env:      map[string]string{pgURIEnv: srv.URI(pgUser, pgPassword())},
		flagFile: "flags/" + pgTable + ".yaml",
		flagKey:  pgFlagKey,
		plain:    plainPG,
		secrets:  []string{pgPassword(), "PLANTED-PG", pgUser + ":", srv.Host()},
		faults: docFaults{
			revoke:   func() { srv.Inject(pgfake.FaultPermission) },
			shutdown: func() { srv.Inject(pgfake.FaultShutdown) },
			drop:     func() { srv.Inject(pgfake.FaultDrop) },
			none:     func() { srv.Inject(pgfake.FaultNone) },
		},
	}
	remote.remoteStore = &remoteStore{
		connection: "    type: postgresql\n    uri: {fromEnv: " + pgURIEnv + "}\n    maxRequestsPerSecond: 50\n",
		put: func(key string, data []byte) {
			table, ok := strings.CutPrefix(key, "flags/")
			require.True(t, ok, key)

			var flags map[string]map[string]any

			require.NoError(t, yaml.Unmarshal(data, &flags))

			rows := make([]pgfake.Row, 0, len(flags))

			for _, name := range slices.Sorted(maps.Keys(flags)) {
				config, err := json.Marshal(flags[name], jsonkit.Wire())
				require.NoError(t, err)

				rows = append(rows, pgfake.JSON(name, string(config)))
			}

			srv.Set("", strings.TrimSuffix(table, ".yaml"), rows...)
		},
		remove: func(key string) {
			srv.Drop("", strings.TrimSuffix(strings.TrimPrefix(key, "flags/"), ".yaml"))
		},
	}

	return remote
}

// plainPG is the flags section of the bootstrap file for the table.
const plainPG = "flags:\n  sources:\n    - {connection: " + connName + ", key: " + pgFlagKey + "}\n"

func pgPassword() string {
	return testsecret.Decode("UExBTlRFRC1QRy1QQVNTV09SRC0zMTQx")
}

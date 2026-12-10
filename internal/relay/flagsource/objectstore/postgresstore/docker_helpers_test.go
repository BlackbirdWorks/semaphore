//go:build docker

package postgresstore_test

import (
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	postgresImage = "postgres:19-alpine"
	rootUser      = "root"
	databaseName  = "flags"
)

// realPostgres is a PostgreSQL server in a container.
type realPostgres struct {
	admin *pgxpool.Pool
	host  string
}

// startPostgres starts the server and returns a pool with the superuser. The container is removed when the test ends.
func startPostgres(t *testing.T) *realPostgres {
	t.Helper()

	ctr, err := postgres.Run(t.Context(), postgresImage, postgres.WithDatabase(databaseName),
		postgres.WithUsername(rootUser), postgres.WithPassword(rootPassword()), postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)

	host, err := ctr.PortEndpoint(t.Context(), "5432/tcp", "")
	require.NoError(t, err)

	admin, err := pgxpool.New(t.Context(), userURI(host, rootUser, rootPassword()))
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	return &realPostgres{admin: admin, host: host}
}

// userURI is the connection string of a user of the database of the tests.
func userURI(host, user, password string) string {
	return "postgres://" + url.UserPassword(user, password).
		String() +
		"@" + host + "/" + databaseName + "?sslmode=disable"
}

// exec runs the statements as the superuser.
func (p *realPostgres) exec(t *testing.T, statements ...string) {
	t.Helper()

	for _, statement := range statements {
		_, err := p.admin.Exec(t.Context(), statement)
		require.NoError(t, err, statement)
	}
}

// createRole creates a login role and returns its connection string. The names and the password are constants of the
// tests.
func (p *realPostgres) createRole(t *testing.T, role, password string) string {
	t.Helper()

	p.exec(t, "CREATE ROLE "+role+" LOGIN PASSWORD '"+password+"'")

	return userURI(p.host, role, password)
}

// goffTable is the table of the example of GO Feature Flag, under the name.
func goffTable(name string) string {
	return `CREATE TABLE ` + name + ` (
    id SERIAL PRIMARY KEY,
    flag_name VARCHAR(255) NOT NULL,
    flagset VARCHAR(255) NOT NULL,
    config JSONB NOT NULL,
    UNIQUE (flag_name, flagset)
)`
}

func rootPassword() string {
	return testsecret.Decode("cm9vdC0=") + "planted-secret-1"
}

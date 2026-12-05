package storebuild

import (
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/pkgs/httpsettings"
)

// CheckClients checks the client section of every connection of the file with the code that the relay builds its
// clients with, and builds none: no secret is resolved, no file is read and nothing is sent. It is what
// `config validate` runs, so that a file that the relay refuses at the start is not reported as valid. The error is a
// [*bootstrap.Error] that names the section and never a value.
func CheckClients(cfg *bootstrap.Config) error {
	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		err := checkClient(cfg.Connections[name])
		if err != nil {
			return &bootstrap.Error{
				Err: bootstrap.ErrInvalidValue, Path: "connections." + name + ".client", Detail: err.Error(),
			}
		}
	}

	return nil
}

func checkClient(conn bootstrap.Connection) error {
	var err error

	switch {
	case conn.HTTP != nil:
		err = httpsettings.Check(conn.HTTP.Client, httpstore.ClientTyped(), "client")
	case conn.Cloud.Repository():
		err = checkRepositoryClient(conn.Cloud)
	case conn.S3 != nil:
		err = connection.CheckClient(connection.KindS3, conn.S3.Endpoint, conn.S3.Client)
	case conn.Kinesis != nil:
		err = connection.CheckClient(connection.KindKinesis, conn.Kinesis.Endpoint, conn.Kinesis.Client)
	case conn.SQS != nil:
		err = connection.CheckClient(connection.KindSQS, conn.SQS.Endpoint, conn.SQS.Client)
	case conn.Redshift != nil:
		err = connection.CheckClient(connection.KindRedshift, conn.Redshift.Endpoint, conn.Redshift.Client)
	case conn.Cloud.DynamoDB() != nil:
		dynamo := conn.Cloud.DynamoDB()
		err = connection.CheckClient(connection.KindDynamoDB, dynamo.Endpoint, dynamo.Client)
	case conn.Cloud.GoogleStorage() != nil:
		err = httpsettings.Check(conn.Cloud.GoogleStorage().Client, nil, "client")
	case conn.Cloud.AzureBlobStorage() != nil:
		err = httpsettings.Check(conn.Cloud.AzureBlobStorage().Client, nil, "client")
	case conn.Cloud.PostgreSQL() != nil:
		err = checkPostgresClient(conn.Cloud.PostgreSQL().Client)
	case conn.Redis != nil:
		err = redisdial.CheckClient(conn.Redis)
	case conn.Valkey != nil:
		err = valkeydial.CheckClient(conn.Valkey)
	}

	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}

func checkRepositoryClient(cloud *bootstrap.CloudConnection) error {
	var raw map[string]any

	switch {
	case cloud.GitHub != nil:
		raw = cloud.GitHub.Client
	case cloud.GitLab != nil:
		raw = cloud.GitLab.Client
	case cloud.Bitbucket != nil:
		raw = cloud.Bitbucket.Client
	}

	return httpsettings.Check(raw, httpstore.ClientTyped(), "client")
}

// checkPostgresClient applies the section to the pool setting that the store starts from, without the URI.
func checkPostgresClient(raw map[string]any) error {
	if len(raw) == 0 {
		return nil
	}

	poolCfg, err := pgxpool.ParseConfig("postgres://user@localhost/db")
	if err != nil {
		return fmt.Errorf("pool setting: %w", err)
	}

	return postgresstore.CheckClient(poolCfg, raw)
}

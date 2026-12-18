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
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
)

// clientRoot is the first element of the path in the messages of the sections.
const clientRoot = "client"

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
		err = httpsettings.Check(conn.HTTP.Client, httpstore.ClientTyped(), clientRoot)
	case conn.Cloud.Repository():
		err = checkRepositoryClient(conn.Cloud)
	case conn.Redis != nil:
		err = redisdial.CheckClient(conn.Redis)
	case conn.Valkey != nil:
		err = valkeydial.CheckClient(conn.Valkey)
	default:
		err = checkCloudClient(conn)
	}

	if err != nil {
		return err
	}

	return nil
}

// checkCloudClient checks the client section of the AWS, the Google, the Azure and the PostgreSQL kinds.
func checkCloudClient(conn bootstrap.Connection) error {
	var err error

	switch {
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
		err = httpsettings.Check(conn.Cloud.GoogleStorage().Client, nil, clientRoot)
	case conn.Cloud.AzureBlobStorage() != nil:
		err = httpsettings.Check(conn.Cloud.AzureBlobStorage().Client, nil, clientRoot)
	case conn.Cloud.PostgreSQL() != nil:
		err = checkPostgresClient(conn.Cloud.PostgreSQL().Client)
	case conn.Cloud.MongoDB() != nil:
		err = mongoclient.CheckSettings(conn.Cloud.MongoDB().Client)
	}

	if err != nil {
		return fmt.Errorf("check client settings: %w", err)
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

	err := httpsettings.Check(raw, httpstore.ClientTyped(), clientRoot)
	if err != nil {
		return fmt.Errorf("check http client settings: %w", err)
	}

	return nil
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

	err = postgresstore.CheckSettings(poolCfg, raw)
	if err != nil {
		return fmt.Errorf("check postgresql client settings: %w", err)
	}

	return nil
}

package usage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/alecthomas/kong"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var (
	// ErrNotDynamoDB is the failure of a connection that is not a dynamodb one.
	ErrNotDynamoDB = errors.New("the connection is not a dynamodb connection")
	// ErrNoConnection is the failure of a connection name that the bootstrap file does not have.
	ErrNoConnection = errors.New("the bootstrap file has no such connection")
	// ErrBadTime is the failure of a --from or --until that is not an RFC 3339 time, a date-time without a zone
	// (read as UTC) or a date.
	ErrBadTime = errors.New(
		"not an RFC 3339 time, a time without a zone (2006-01-02T15:04:05, UTC) or a date (2006-01-02)",
	)
)

// HelpVars returns the kong interpolation variables used by [Cmd] help tags.
func HelpVars() kong.Vars {
	return kong.Vars{
		"helpUsage": "Work on the usage counters of a DynamoDB table",
		"helpUsageRollup": "Fold closed usage buckets into one aggregate item for each shard (the relays do it by " +
			"themselves unless rollUp is false in their exporter entry)",
		"helpUsageConfig":     "Bootstrap file with the connections (or SEMAPHORE_CONFIG)",
		"helpUsageConnection": "Name of the dynamodb connection of the bootstrap file",
		"helpUsageTable":      "Table of the usage exporter (its tableName; default semaphore_usage)",
		"helpUsageFlagSet":    "Flag set to fold; repeat the flag for more",
		"helpUsageFrom":       "Start of the window: the buckets that start at or after it (RFC 3339 or 2006-01-02, UTC)",
		"helpUsageUntil":      "End of the window: the buckets that start before it (default now)",
		"helpUsageKind":       "Bucket kind to fold: hour or day; repeat the flag for both (default both)",
		"helpUsageForce": "Fold the buckets of the window whatever their marker says, even a confirmed one (the remedy " +
			"for a replication outage longer than the confirm delay)",
	}
}

// Cmd is the usage command group.
type Cmd struct {
	Rollup RollupCmd `cmd:"" help:"${helpUsageRollup}"`
}

// RollupCmd folds the closed buckets of a window.
type RollupCmd struct {
	Config     string   `help:"${helpUsageConfig}"     name:"config"           short:"c"`
	Connection string   `help:"${helpUsageConnection}" name:"connection"       required:"true"`
	Table      string   `help:"${helpUsageTable}"      name:"table"`
	From       string   `help:"${helpUsageFrom}"       name:"from"             required:"true"`
	Until      string   `help:"${helpUsageUntil}"      name:"until"`
	FlagSets   []string `help:"${helpUsageFlagSet}"    name:"flag-set"         required:"true"`
	Kinds      []string `enum:"hour,day"               help:"${helpUsageKind}" name:"kind"`
	Force      bool     `help:"${helpUsageForce}"      name:"force"`
}

// Deps are the parts of the outside world that the command uses.
type Deps struct {
	// LookupEnv reads an environment variable (secrets and SEMAPHORE_* overrides).
	LookupEnv func(string) (string, bool)
	// ReadFile reads the bootstrap file and file secrets.
	ReadFile func(string) ([]byte, error)
	// Connect builds the DynamoDB client of a connection; nil means the connection factory of the relay.
	Connect func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (dynamodbstore.RollUpClient, error)
	// Now is the clock; nil means the clock of the process.
	Now func() time.Time
}

// connectName names the connection in the factory: the command has one.
const connectName = "usage"

// connectFactory is the default [Deps.Connect]: the client of the connection factory of the relay (region, endpoint,
// credentials, timeouts, retry and client spans).
func connectFactory(
	ctx context.Context, conn *bootstrap.Connection, secrets bootstrap.LoadOptions,
) (*dynamodb.Client, error) {
	spec, err := storebuild.ConnectionSpec(*conn, secrets)
	if err != nil {
		return nil, fmt.Errorf("dynamodb: %w", err)
	}

	factory := connection.New()

	err = factory.Set(connectName, spec)
	if err != nil {
		return nil, fmt.Errorf("dynamodb: %w", err)
	}

	client, err := factory.DynamoDB(ctx, connectName)
	if err != nil {
		return nil, fmt.Errorf("dynamodb: %w", err)
	}

	return client, nil
}

// requestTimeout is the request timeout of the connection, or the default of the cloud stores.
func requestTimeout(t *bootstrap.Timeouts) time.Duration {
	if t == nil || t.Request == nil {
		return storekit.DefaultCloudRequestTimeout
	}

	return time.Duration(*t.Request)
}

func parseTime(text string) (time.Time, error) {
	// a time with no zone is UTC, as everywhere in the product
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02"} {
		got, err := time.Parse(layout, text)
		if err == nil {
			return got.UTC(), nil
		}
	}

	return time.Time{}, fmt.Errorf("%w: %q", ErrBadTime, text)
}

// Run folds the window and prints what was done, as counts.
func (cmd *RollupCmd) Run(ctx context.Context, streams *helper.Streams, deps *Deps) error {
	opts, err := cmd.options()
	if err != nil {
		return err
	}

	secrets := bootstrap.LoadOptions{LookupEnv: deps.LookupEnv, ReadFile: deps.ReadFile, SkipRelayChecks: true}

	cfg, err := bootstrap.Load(&bootstrap.Overrides{Config: cmd.Config}, secrets)
	if err != nil {
		return fmt.Errorf("bootstrap file: %w", err)
	}

	conn, ok := cfg.Connections[cmd.Connection]
	if !ok {
		return fmt.Errorf("%w: %w: %q", helper.ErrUsage, ErrNoConnection, cmd.Connection)
	}

	if conn.Cloud.DynamoDB() == nil {
		return fmt.Errorf("%w: %w: %q", helper.ErrUsage, ErrNotDynamoDB, cmd.Connection)
	}

	var client dynamodbstore.RollUpClient

	if deps.Connect != nil {
		client, err = deps.Connect(ctx, &conn, secrets)
	} else {
		client, err = connectFactory(ctx, &conn, secrets)
	}

	if err != nil {
		return fmt.Errorf("connection %q: %w", cmd.Connection, err)
	}

	// each call to DynamoDB has the request timeout of the connection; the fold as a whole has none
	clientOpts := append(
		nowOption(deps),
		dynamodbstore.WithTable(dynamoTable(cmd.Table)),
		dynamodbstore.WithRequestTimeout(requestTimeout(conn.Cloud.DynamoDB().Timeouts)),
	)

	roller, err := dynamodbstore.NewRoller(client, clientOpts...)
	if err != nil {
		return fmt.Errorf("roll-up: %w", err)
	}

	report, err := roller.RollUp(ctx, opts)
	writeErr := printReport(streams.Stdout, &report)

	if err != nil {
		if writeErr != nil {
			return errors.Join(fmt.Errorf("roll-up: %w", err), fmt.Errorf("write report: %w", writeErr))
		}

		return fmt.Errorf("roll-up: %w", err)
	}

	if writeErr != nil {
		// the roll-up itself is done: only its report did not reach the output
		return fmt.Errorf("write report (the roll-up completed): %w", writeErr)
	}

	return nil
}

func (cmd *RollupCmd) options() (*dynamodbstore.RollUpOptions, error) {
	from, err := parseTime(cmd.From)
	if err != nil {
		return nil, fmt.Errorf("%w: --from: %w", helper.ErrUsage, err)
	}

	opts := &dynamodbstore.RollUpOptions{From: from, FlagSets: slices.Clone(cmd.FlagSets), Force: cmd.Force}

	if cmd.Until != "" {
		opts.Until, err = parseTime(cmd.Until)
		if err != nil {
			return nil, fmt.Errorf("%w: --until: %w", helper.ErrUsage, err)
		}
	}

	for _, kind := range cmd.Kinds {
		if kind == "day" {
			opts.Kinds = append(opts.Kinds, store.Day)
		} else {
			opts.Kinds = append(opts.Kinds, store.Hour)
		}
	}

	return opts, nil
}

func dynamoTable(name string) string {
	if name == "" {
		return dynamoschema.DefaultTable
	}

	return name
}

func nowOption(deps *Deps) []dynamodbstore.Option {
	if deps.Now == nil {
		return nil
	}

	return []dynamodbstore.Option{dynamodbstore.WithNow(deps.Now)}
}

// printReport writes the typed report as "name: count" lines.
func printReport(out io.Writer, report *dynamodbstore.RollUpReport) error {
	var text strings.Builder

	for _, line := range []struct {
		name  string
		count int
	}{
		{"buckets folded", report.BucketsFolded}, {"buckets final", report.BucketsFinal},
		{"buckets done", report.BucketsDone}, {"buckets waiting", report.BucketsWaiting},
		{"shards written", report.ShardsFolded}, {"shards unchanged", report.ShardsSkipped},
		{"items written", report.ItemsWritten}, {"reads", report.Reads}, {"writes", report.Writes},
	} {
		fmt.Fprintf(&text, "%s: %d\n", line.name, line.count)
	}

	_, err := io.WriteString(out, text.String())
	if err != nil {
		return fmt.Errorf("write: %w", err)
	}

	return nil
}

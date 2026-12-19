package redshiftexporter_test

import (
	"context"
	"log/slog"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redshiftexporter"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	bigFlag    = "big-flag"
	jsonParse  = "JSON_PARSE(:p"
	oneWarning = "count=1"

	// The limits of the Redshift Data API, as the exporter documents them.
	statementBytesLimit = 100 * 1024
	paramBytesLimit     = 180 * 1024

	// A batch is at most 40 statements and 1 MB.
	statementsPerBatchLimit = 40
	batchBytesLimit         = 1 << 20

	featureColumns = `("kind", "context_kind", "user_key", "creation_date", "key", "variation", ` +
		`"value", "default", "version", "source", "metadata")`
	createFeatureTable = `CREATE TABLE IF NOT EXISTS "feature_flag_evaluations" ("kind" VARCHAR(50), ` +
		`"context_kind" VARCHAR(50), "user_key" VARCHAR(512), "creation_date" BIGINT, "key" VARCHAR(256), ` +
		`"variation" VARCHAR(256), "value" SUPER, "default" BOOLEAN, "version" VARCHAR(64), ` +
		`"source" VARCHAR(64), "metadata" SUPER)`
	createTrackingTable = `CREATE TABLE IF NOT EXISTS "tracking_events" ("kind" VARCHAR(50), ` +
		`"context_kind" VARCHAR(50), "user_key" VARCHAR(512), "creation_date" BIGINT, "key" VARCHAR(256), ` +
		`"tracking_details" SUPER, "evaluation_context" SUPER)`
	usageInsert = `INSERT INTO "flag_usage" ("kind", "flag_set", "key", "count", "last_used", "window_start", ` +
		`"window_end", "creation_date") VALUES `
	trackingInsert = `INSERT INTO "tracking_events" ("kind", "context_kind", "user_key", "creation_date", "key", ` +
		`"tracking_details", "evaluation_context") VALUES `
)

var paramRegex = regexp.MustCompile(`:p\d+`)

const (
	maliciousText  = "x'); DROP TABLE feature_flag_evaluations; --"
	didNotComplete = "did not complete"
	lastDescribe   = "last describe statement error"
	nullJSON       = "null"
	trueJSON       = "true"
)

func featureOnly() []exporter.ExportableEvent {
	return []exporter.ExportableEvent{newFeatureEvent(0)}
}

func firstID() []string {
	return []string{statementID(1)}
}

func injectedEvent() *exporter.FeatureEvent {
	event := newFeatureEvent(0)
	event.UserKey, event.Key = maliciousText, maliciousText

	return event
}

func truncatedEvent() *exporter.FeatureEvent {
	event := newFeatureEvent(0)
	event.UserKey = strings.Repeat("a", 511) + "é" // 513 bytes, "é" is 2 bytes
	event.Key = strings.Repeat("k", 300)
	event.Variation = strings.Repeat("😀", 70) // 280 bytes, 4 bytes per rune
	event.Version = "v1\xff"                  // invalid UTF-8
	event.Default = true

	return event
}

// executions lists the calls of n statements that ran to the end.
func executions(count int) []string {
	targets := make([]string, 0, 2*count)

	for range count {
		targets = append(targets, targetBatch, targetDescribe)
	}

	return targets
}

// featureInsert is the INSERT of one feature event of newFeatureEvent.
func featureInsert(table string) string {
	return `INSERT INTO "` + table + `" ` + featureColumns + ` VALUES ` +
		`(:p0, :p1, :p2, 1617970547, :p3, :p4, JSON_PARSE(:p5), FALSE, :p6, :p7, JSON_PARSE(:p8))`
}

func featureParams() map[string]string {
	return map[string]string{
		"p0": fixtures.KindFeature, "p1": fixtures.ContextKindUser, "p2": "user-0", "p3": fixtures.FlagKeyGeneric,
		"p4": fixtures.VariationA, "p5": trueJSON, "p6": "v1", "p7": sourceServer, "p8": nullJSON,
	}
}

func cluster() wantBatch {
	return wantBatch{Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Params: map[string]string{}}
}

func clusterWith(sqls []string, params map[string]string) wantBatch {
	batch := cluster()
	batch.Sqls = sqls

	if params != nil {
		batch.Params = params
	}

	return batch
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	assert.True(t, (&redshiftexporter.Exporter{}).IsBulk(), "Redshift exporter is a bulk one")
}

func TestIsValidTableName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		table string
		want  bool
	}{
		{name: "empty", table: "", want: true},
		{name: "table", table: "feature_flag_evaluations", want: true},
		{name: "schema and table", table: "analytics.goff_events$1", want: true},
		{name: "starts with a digit", table: "1events", want: false},
		{name: "too many parts", table: "db.schema.table", want: false},
		{name: "injection", table: "events; DROP TABLE users", want: false},
		{name: "quoted", table: `"events"`, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redshiftexporter.IsValidTableName(tt.table))
		})
	}
}

type exportCase struct {
	cfg         *settings
	name        string
	events      []exporter.ExportableEvent
	wantErr     []string
	wantNotErr  []string
	wantTargets []string
	wantBatches []wantBatch
	script      behaviour
	runs        int
}

func exportRows() []exportCase {
	return []exportCase{
		{
			name: "feature events",
			cfg: &settings{
				Cluster:  fixtures.MyCluster,
				Database: fixtures.DatabaseAnalytics,
				DBUser:   fixtures.GoffWriter,
				Table:    "feature_table",
			},
			events: []exporter.ExportableEvent{newFeatureEvent(0)},
			wantBatches: []wantBatch{{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, DBUser: fixtures.GoffWriter,
				Sqls: []string{featureInsert("feature_table")}, Params: featureParams(),
			}},
			wantTargets: executions(1),
		},
		{
			name: "tracking events",
			cfg: &settings{
				Workgroup: fixtures.MyWorkgroup, Database: fixtures.DatabaseAnalytics, Secret: secretARN(),
			},
			events: []exporter.ExportableEvent{&exporter.TrackingEvent{
				Kind: fixtures.KindTracking, ContextKind: fixtures.ContextKindUser, UserKey: fixtures.UserKeyUser,
				CreationDate: 1617970547, Key: fixtures.TrackingEventKey,
				TrackingDetails: map[string]any{"amount": 42}, EvaluationContext: map[string]any{"country": "FR"},
			}},
			wantBatches: []wantBatch{{
				Workgroup: fixtures.MyWorkgroup, Database: fixtures.DatabaseAnalytics, Secret: secretARN(),
				Sqls: []string{trackingInsert + `(:p0, :p1, :p2, 1617970547, :p3, JSON_PARSE(:p4), JSON_PARSE(:p5))`},
				Params: map[string]string{
					"p0": fixtures.KindTracking, "p1": fixtures.ContextKindUser, "p2": fixtures.UserKeyUser,
					"p3": fixtures.TrackingEventKey, "p4": `{"amount":42}`, "p5": `{"country":"FR"}`,
				},
			}},
			wantTargets: executions(1),
		},
		{
			name: "usage records go to the usage table",
			cfg: &settings{
				Workgroup: fixtures.MyWorkgroup, Database: fixtures.DatabaseAnalytics, Secret: secretARN(),
			},
			events: []exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
				FlagSet:     "tenant",
				Key:         "flag-a",
				Count:       5,
				LastUsed:    time.Date(2026, time.December, 9, 10, 0, 42, 0, time.UTC),
				WindowStart: time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC),
				WindowEnd:   time.Date(2026, time.December, 9, 10, 1, 0, 0, time.UTC),
			})},
			wantBatches: []wantBatch{{
				Workgroup: fixtures.MyWorkgroup, Database: fixtures.DatabaseAnalytics, Secret: secretARN(),
				Sqls: []string{usageInsert + `(:p0, :p1, :p2, 5, :p3, :p4, :p5, 1796810460)`},
				Params: map[string]string{
					"p0": "usage", "p1": "tenant", "p2": "flag-a", "p3": "2026-12-09T10:00:42.000Z",
					"p4": "2026-12-09T10:00:00.000Z", "p5": "2026-12-09T10:01:00.000Z",
				},
			}},
			wantTargets: executions(1),
		},
		{
			name: "default table", cfg: clusterSettings(), events: featureOnly(),
			wantBatches: []wantBatch{clusterWith(
				[]string{featureInsert("feature_flag_evaluations")}, featureParams())},
			wantTargets: executions(1),
		},
		{
			// "order" is a reserved word: it is quoted.
			name: "quoted schema and table",
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Table: "goff.order",
				AutoMigrate: true,
			},
			events: featureOnly(),
			wantBatches: []wantBatch{
				clusterWith(
					[]string{strings.Replace(createFeatureTable, `"feature_flag_evaluations"`, `"goff"."order"`, 1)},
					nil,
				),
				clusterWith([]string{featureInsert(`goff"."order`)},
					featureParams()),
			},
			wantTargets: executions(2),
		},
		{
			name: "values are parameters", cfg: clusterSettings(),
			events: []exporter.ExportableEvent{injectedEvent()},
			wantBatches: []wantBatch{clusterWith([]string{featureInsert("feature_flag_evaluations")}, map[string]string{
				"p0": fixtures.KindFeature, "p1": fixtures.ContextKindUser, "p2": maliciousText, "p3": maliciousText,
				"p4": fixtures.VariationA, "p5": trueJSON, "p6": "v1", "p7": sourceServer, "p8": nullJSON,
			})},
			wantTargets: executions(1),
		},
		{
			name: "text values are cut", cfg: clusterSettings(),
			events: []exporter.ExportableEvent{truncatedEvent()},
			wantBatches: []wantBatch{clusterWith(
				[]string{strings.Replace(featureInsert("feature_flag_evaluations"), "FALSE", "TRUE", 1)},
				map[string]string{
					"p0": fixtures.KindFeature, "p1": fixtures.ContextKindUser, "p2": strings.Repeat("a", 511),
					"p3": strings.Repeat("k", 256), "p4": strings.Repeat("😀", 64), "p5": trueJSON,
					"p6": "v1�", "p7": sourceServer, "p8": nullJSON,
				})},
			wantTargets: executions(1),
		},
		{
			name: "connection A", events: featureOnly(),
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Region: "eu-west-1", KeyID: "AKIDA",
			},
			wantBatches: []wantBatch{clusterWith(
				[]string{featureInsert("feature_flag_evaluations")}, featureParams())},
			wantTargets: executions(1),
		},
		{
			name: "connection B", events: featureOnly(),
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Region: "us-east-2", KeyID: "AKIDB",
			},
			wantBatches: []wantBatch{clusterWith(
				[]string{featureInsert("feature_flag_evaluations")}, featureParams())},
			wantTargets: executions(1),
		},
		{name: "empty list", events: []exporter.ExportableEvent{}},
		{name: "unsupported event", events: []exporter.ExportableEvent{unsupportedEvent{}}},
	}
}

func migrationRows() []exportCase {
	return []exportCase{
		{
			name: "feature table is created once", cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, AutoMigrate: true,
			},
			events: featureOnly(), runs: 2,
			wantBatches: []wantBatch{
				clusterWith([]string{createFeatureTable}, nil),
				clusterWith([]string{featureInsert("feature_flag_evaluations")}, featureParams()),
				clusterWith([]string{featureInsert("feature_flag_evaluations")}, featureParams()),
			},
			wantTargets: executions(3),
		},
		{
			name: "tracking table is created once",
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, AutoMigrate: true,
			},
			events: []exporter.ExportableEvent{
				&exporter.TrackingEvent{
					Kind:              fixtures.KindTracking,
					Key:               fixtures.TrackingEventKey,
					ContextKind:       "",
					UserKey:           "",
					CreationDate:      0,
					EvaluationContext: nil,
					TrackingDetails:   nil,
				},
			},
			runs: 2,
			wantBatches: []wantBatch{
				clusterWith([]string{createTrackingTable}, nil),
				clusterWith(
					[]string{trackingInsert + `(:p0, '', '', 0, :p1, JSON_PARSE(:p2), JSON_PARSE(:p3))`},
					map[string]string{
						"p0": fixtures.KindTracking,
						"p1": fixtures.TrackingEventKey,
						"p2": nullJSON,
						"p3": nullJSON,
					},
				),
				clusterWith(
					[]string{trackingInsert + `(:p0, '', '', 0, :p1, JSON_PARSE(:p2), JSON_PARSE(:p3))`},
					map[string]string{
						"p0": fixtures.KindTracking,
						"p1": fixtures.TrackingEventKey,
						"p2": nullJSON,
						"p3": nullJSON,
					},
				),
			},
			wantTargets: executions(3),
		},
		{
			name: "no table without AutoMigrate", cfg: clusterSettings(), events: featureOnly(), runs: 2,
			wantBatches: []wantBatch{
				clusterWith([]string{featureInsert("feature_flag_evaluations")}, featureParams()),
				clusterWith([]string{featureInsert("feature_flag_evaluations")}, featureParams()),
			},
			wantTargets: executions(2),
		},
		{
			name: "a failed table creation is retried", events: featureOnly(), runs: 2,
			cfg: &settings{Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, AutoMigrate: true},
			script: behaviour{executeFaults: []*apiFault{
				{Code: codeValidation, Message: "create failed", Status: 400},
			}},
			wantErr: []string{"create failed"},
			wantBatches: []wantBatch{
				clusterWith([]string{createFeatureTable}, nil),
				clusterWith([]string{createFeatureTable}, nil),
				clusterWith([]string{featureInsert("feature_flag_evaluations")}, featureParams()),
			},
			wantTargets: append([]string{targetBatch}, executions(2)...),
		},
	}
}

func failureRows() []exportCase {
	return []exportCase{
		{
			name: "missing database", cfg: &settings{Cluster: fixtures.MyCluster}, events: featureOnly(),
			wantErr: []string{"redshift exporter: Database is required"},
		},
		{
			name:    "missing cluster and workgroup",
			cfg:     &settings{Database: fixtures.DatabaseAnalytics},
			events:  featureOnly(),
			wantErr: []string{"redshift exporter: one of ClusterIdentifier or WorkgroupName is required"},
		},
		{
			name: "cluster and workgroup", events: featureOnly(),
			cfg: &settings{
				Database: fixtures.DatabaseAnalytics, Cluster: fixtures.MyCluster, Workgroup: fixtures.MyWorkgroup,
			},
			wantErr: []string{"redshift exporter: ClusterIdentifier and WorkgroupName are mutually exclusive"},
		},
		{
			name: "invalid table name", events: featureOnly(),
			cfg: &settings{
				Database: fixtures.DatabaseAnalytics, Cluster: fixtures.MyCluster, Table: "events; DROP TABLE users",
			},
			wantErr: []string{`redshift exporter: invalid table name "events; DROP TABLE users"`},
		},
		{
			name: "mixed event types",
			cfg:  clusterSettings(),
			events: []exporter.ExportableEvent{
				newFeatureEvent(0),
				&exporter.TrackingEvent{
					Key:               fixtures.TrackingEventKey,
					Kind:              "",
					ContextKind:       "",
					UserKey:           "",
					CreationDate:      0,
					EvaluationContext: nil,
					TrackingDetails:   nil,
				},
			},
			wantErr: []string{"redshift exporter received mixed event types"},
		},
		{
			name:    "execute error",
			cfg:     clusterSettings(),
			events:  featureOnly(),
			script:  behaviour{executeFaults: []*apiFault{denied()}},
			wantErr: []string{"redshift exporter: execute statement", "AccessDeniedException: not authorized"},
			wantBatches: []wantBatch{
				clusterWith([]string{featureInsert("feature_flag_evaluations")}, featureParams()),
			},
			wantTargets: []string{targetBatch},
		},
		{
			name: "errors do not leak credentials", events: featureOnly(),
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, DBUser: fixtures.GoffWriter,
				Secret: secretARN(),
			},
			script:     behaviour{statuses: []string{statusFailed}, statusError: "permission denied"},
			wantErr:    []string{"FAILED: permission denied"},
			wantNotErr: []string{fixtures.GoffWriter, "secretsmanager"},
			wantBatches: []wantBatch{{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, DBUser: fixtures.GoffWriter,
				Secret: secretARN(), Sqls: []string{featureInsert("feature_flag_evaluations")},
				Params: featureParams(),
			}},
			wantTargets: executions(1),
		},
	}
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	tests := slices.Concat(exportRows(), migrationRows(), failureRows())

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runExportCase(t, &tt)
		})
	}
}

// runExportCase exports the events of the row (more than once when it asks for it) and checks the errors, the
// targets, the batches and the transactions.
func runExportCase(t *testing.T, tt *exportCase) {
	t.Helper()

	fake := newFakeRedshift(t, &tt.script)
	cfg := tt.cfg

	if cfg == nil {
		cfg = &settings{}
	}

	exp := cfg.exporter(fake.url)

	runs := max(tt.runs, 1)
	for run := range runs {
		err := exp.Export(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), tt.events)

		if len(tt.wantErr) == 0 || run > 0 {
			require.NoError(t, err, "run %d", run)

			continue
		}

		require.Error(t, err)

		assertErrorTexts(t, err, tt.wantErr, tt.wantNotErr)
	}

	if len(tt.wantTargets) == 0 {
		assert.Empty(t, fake.targets())
	} else {
		assert.Equal(t, tt.wantTargets, fake.targets())
	}

	got := make([]wantBatch, 0, len(tt.wantBatches))
	for _, b := range fake.batches() {
		got = append(got, b.summary())
	}

	if len(tt.wantBatches) == 0 {
		assert.Empty(t, got)
	} else {
		assert.Equal(t, tt.wantBatches, got)
	}

	assertTransactions(t, fake, cfg.Region, cfg.KeyID)
}

// assertErrorTexts checks that the error holds every text of want and none of notWant.
func assertErrorTexts(t *testing.T, err error, want, notWant []string) {
	t.Helper()

	for _, text := range want {
		require.ErrorContains(t, err, text)
	}

	for _, text := range notWant {
		assert.NotContains(t, err.Error(), text)
	}
}

func TestExporter_Export_Batches(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		events         []exporter.ExportableEvent
		wantStatements []int
	}{
		{name: "rows limit", events: smallTrackingEvents(1001), wantStatements: []int{3}},
		{
			name:           "statement size limit",
			events:         bigFeatureEvents(10, statementBytesLimit/4),
			wantStatements: []int{2, 2},
		},
		{
			name:           "batch size limit",
			events:         bigFeatureEvents(60, statementBytesLimit/4),
			wantStatements: []int{2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
		},
		{
			name:           "many rows",
			events:         smallTrackingEvents(20001),
			wantStatements: []int{3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 2},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeRedshift(t, &behaviour{})
			exp := clusterSettings().exporter(fake.url)

			require.NoError(t, exp.Export(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), tt.events))

			var rows int

			gotStatements := make([]int, 0, len(fake.batches()))

			for _, batch := range fake.batches() {
				gotStatements = append(gotStatements, len(batch.Sqls))
				assertBatchLimits(t, batch)

				for _, sql := range batch.Sqls {
					rows += strings.Count(sql, jsonParse) / 2
				}
			}

			assert.Equal(t, tt.wantStatements, gotStatements)
			assert.Equal(t, len(tt.events), rows)
		})
	}
}

// assertBatchLimits checks the limits of the Data API and that the parameters of a batch are all unique and used.
func assertBatchLimits(t *testing.T, batch *batchRequest) {
	t.Helper()

	names := map[string]struct{}{}
	paramBytes := 0

	for _, p := range batch.Parameters {
		names[":"+p.Name] = struct{}{}
		paramBytes += len(p.Name) + len(p.Value)
	}

	assert.Len(t, names, len(batch.Parameters))
	assert.LessOrEqual(t, paramBytes, paramBytesLimit)
	assert.LessOrEqual(t, len(batch.Sqls), statementsPerBatchLimit)

	used := map[string]struct{}{}
	batchBytes := paramBytes

	for _, sql := range batch.Sqls {
		batchBytes += len(sql)

		assert.LessOrEqual(t, len(sql), statementBytesLimit)

		for _, placeholder := range paramRegex.FindAllString(sql, -1) {
			used[placeholder] = struct{}{}
		}
	}

	assert.Equal(t, names, used)
	assert.LessOrEqual(t, batchBytes, batchBytesLimit)
}

func TestExporter_Export_Skipped(t *testing.T) {
	t.Parallel()

	oversize := func(modify func(*exporter.FeatureEvent)) []exporter.ExportableEvent {
		event := newFeatureEvent(1)
		event.Key, event.UserKey = bigFlag, secretUser()
		modify(event)

		return []exporter.ExportableEvent{newFeatureEvent(0), event, newFeatureEvent(2)}
	}
	bad := func(modify func(*exporter.FeatureEvent)) []exporter.ExportableEvent {
		event := &exporter.FeatureEvent{
			Key:          fixtures.FlagKeyBad,
			UserKey:      secretUser(),
			Kind:         "",
			ContextKind:  "",
			CreationDate: 0,
			Variation:    "",
			Value:        nil,
			Default:      false,
			Version:      "",
			Source:       "",
			Metadata:     nil,
		}
		modify(event)

		return []exporter.ExportableEvent{newFeatureEvent(0), event, newFeatureEvent(2)}
	}
	badTracking := func(modify func(*exporter.TrackingEvent)) []exporter.ExportableEvent {
		event := &exporter.TrackingEvent{
			Key:               fixtures.FlagKeyBad,
			UserKey:           secretUser(),
			Kind:              "",
			ContextKind:       "",
			CreationDate:      0,
			EvaluationContext: nil,
			TrackingDetails:   nil,
		}
		modify(event)

		return []exporter.ExportableEvent{
			&exporter.TrackingEvent{
				Key:               fixtures.TrackingEventKey,
				Kind:              "",
				ContextKind:       "",
				UserKey:           "",
				CreationDate:      0,
				EvaluationContext: nil,
				TrackingDetails:   nil,
			}, event,
			&exporter.TrackingEvent{
				Key:               fixtures.TrackingEventKey,
				Kind:              "",
				ContextKind:       "",
				UserKey:           "",
				CreationDate:      0,
				EvaluationContext: nil,
				TrackingDetails:   nil,
			},
		}
	}

	const (
		tooLarge      = "too large for Redshift"
		notJSON       = "cannot be converted to JSON"
		unsupported   = "marshal from Go"
		defaultTable  = "feature_flag_evaluations"
		trackingTable = "tracking_events"
	)

	tests := []struct {
		name       string
		wantTable  string
		events     []exporter.ExportableEvent
		wantLogs   []string
		wantRows   int
		autoCreate bool
	}{
		{
			name: "JSON value larger than a VARCHAR", wantRows: 2, wantTable: defaultTable,
			events:   oversize(func(e *exporter.FeatureEvent) { e.Value = strings.Repeat("a", 65535) }),
			wantLogs: []string{levelWarn, tooLarge, oneWarning, bigFlag},
		},
		{
			name: "row larger than a statement", wantRows: 2, wantTable: defaultTable,
			events: oversize(func(e *exporter.FeatureEvent) {
				e.Value = strings.Repeat("a", 60000)
				e.Metadata = map[string]any{"big": strings.Repeat("b", 60000)}
			}),
			wantLogs: []string{levelWarn, tooLarge, oneWarning, bigFlag},
		},
		{
			name: "only an oversized row", autoCreate: true,
			events: []exporter.ExportableEvent{func() *exporter.FeatureEvent {
				event := newFeatureEvent(0)
				event.Value = strings.Repeat("a", 65535)

				return event
			}()},
			wantLogs: []string{tooLarge},
		},
		{
			name: "feature value NaN", wantRows: 2, wantTable: defaultTable,
			events:   bad(func(e *exporter.FeatureEvent) { e.Value = math.NaN() }),
			wantLogs: []string{levelWarn, notJSON, oneWarning, fixtures.FlagKeyBad, "unsupported value: NaN"},
		},
		{
			name: "feature value of an unsupported type", wantRows: 2, wantTable: defaultTable,
			events:   bad(func(e *exporter.FeatureEvent) { e.Value = make(chan int) }),
			wantLogs: []string{notJSON, oneWarning, fixtures.FlagKeyBad, unsupported},
		},
		{
			name: "feature metadata of an unsupported type", wantRows: 2, wantTable: defaultTable,
			events: bad(func(e *exporter.FeatureEvent) {
				e.Metadata = map[string]any{fixtures.BadContent: make(chan int)}
			}),
			wantLogs: []string{notJSON, oneWarning, fixtures.FlagKeyBad, unsupported},
		},
		{
			name: "tracking details of an unsupported type", wantRows: 2, wantTable: trackingTable,
			events: badTracking(func(e *exporter.TrackingEvent) {
				e.TrackingDetails = map[string]any{fixtures.BadContent: make(chan int)}
			}),
			wantLogs: []string{notJSON, oneWarning, fixtures.FlagKeyBad, unsupported},
		},
		{
			name: "tracking evaluation context infinity", wantRows: 2, wantTable: trackingTable,
			events: badTracking(func(e *exporter.TrackingEvent) {
				e.EvaluationContext = map[string]any{fixtures.BadContent: math.Inf(1)}
			}),
			wantLogs: []string{notJSON, oneWarning, fixtures.FlagKeyBad, "unsupported value: +Inf"},
		},
		{
			name: "only an event that is not JSON", autoCreate: true,
			events: []exporter.ExportableEvent{&exporter.FeatureEvent{
				Key:          "flag",
				Value:        math.NaN(),
				Kind:         "",
				ContextKind:  "",
				UserKey:      "",
				CreationDate: 0,
				Variation:    "",
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			}},
			wantLogs: []string{notJSON},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeRedshift(t, &behaviour{})
			cfg := clusterSettings()
			cfg.AutoMigrate = tt.autoCreate
			logger, logs := textLogger()

			skips := new(exporter.SkipCounter)
			ctx := exporter.WithSkipCounter(logctx.With(t.Context(), logger), skips)

			require.NoError(t, cfg.exporter(fake.url).Export(ctx, tt.events))

			// every event that is not in a row was reported as skipped, so it is not counted as exported
			assert.Equal(t, int64(len(tt.events)-tt.wantRows), skips.Count())

			batches := fake.batches()
			if tt.wantRows == 0 {
				assert.Empty(t, fake.calls(), "nothing is sent when every row is skipped")
			} else {
				require.Len(t, batches, 1)
				assert.Equal(t, tt.wantRows, strings.Count(batches[0].Sqls[0], jsonParse)/2)
				assert.Contains(t, batches[0].Sqls[0], `INSERT INTO "`+tt.wantTable+`"`)
				assert.NotContains(t, strings.Join(batches[0].Sqls, ""), fixtures.FlagKeyBad)

				for _, p := range batches[0].Parameters {
					assert.NotContains(t, []string{bigFlag, fixtures.FlagKeyBad}, p.Value)
				}
			}

			for _, want := range tt.wantLogs {
				assert.Contains(t, logs.String(), want)
			}

			assert.NotContains(t, logs.String(), secretUser())
		})
	}
}

func TestExporter_Export_Concurrent(t *testing.T) {
	t.Parallel()

	const callers = 16

	fake := newFakeRedshift(t, &behaviour{})
	exp := clusterSettings().exporter(fake.url)
	errs := make([]error, callers)

	var wg sync.WaitGroup

	for i := range callers {
		wg.Go(func() {
			errs[i] = exp.Export(
				logctx.With(t.Context(), slog.New(slog.DiscardHandler)),
				[]exporter.ExportableEvent{newFeatureEvent(i)},
			)
		})
	}

	wg.Wait()

	assert.Equal(t, make([]error, callers), errs)
	assert.Len(t, fake.batches(), callers)
}

type statementCase struct {
	wantErrIs      error
	cfg            *settings
	name           string
	events         []exporter.ExportableEvent
	wantErr        []string
	wantNotErr     []string
	wantCancelled  []string
	script         behaviour
	wantDescribes  int
	wantBatches    int
	wantWaitSecond int
	cancelContext  bool
}

func outcomeRows() []statementCase {
	return []statementCase{
		{
			name: "polls until finished", cfg: clusterSettings(), events: featureOnly(), wantBatches: 1,
			script:        behaviour{statuses: []string{"SUBMITTED", statusStarted, statusFinished}},
			wantDescribes: 3, wantWaitSecond: 10,
		},
		{
			name: "failed statement", cfg: clusterSettings(), events: featureOnly(), wantBatches: 1,
			script: behaviour{
				statuses: []string{
					"PICKED",
					statusFailed,
				},
				statusError: `ERROR: relation "feature_flag_evaluations" does not exist`,
			},
			wantErr:       []string{`FAILED: ERROR: relation "feature_flag_evaluations" does not exist`},
			wantDescribes: 2,
		},
		{
			name: "failed sub statement", cfg: clusterSettings(), events: featureOnly(), wantBatches: 1,
			script:        behaviour{statuses: []string{statusFailed}, subStatementError: "ERROR: value too long"},
			wantErr:       []string{"FAILED: ERROR: value too long"},
			wantDescribes: 1,
		},
		{
			name: "aborted statement", cfg: clusterSettings(), events: featureOnly(), wantBatches: 1,
			script:        behaviour{statuses: []string{statusAborted}},
			wantErr:       []string{"ABORTED"},
			wantDescribes: 1,
		},
		{
			name: "transient describe errors", cfg: clusterSettings(), events: featureOnly(), wantBatches: 1,
			script:        behaviour{describeFaults: []*apiFault{throttling(), throttling()}},
			wantDescribes: 3,
		},
		{
			name: "retryable API describe errors", cfg: clusterSettings(), events: featureOnly(), wantBatches: 1,
			script:        behaviour{describeFaults: []*apiFault{throttling(), internal(), unavailable()}},
			wantDescribes: 4,
		},
		{
			name:          "access denied describe error fails fast",
			cfg:           clusterSettings(),
			events:        featureOnly(),
			wantBatches:   1,
			script:        behaviour{describeFault: denied()},
			wantErr:       []string{"describe statement", codeDenied},
			wantDescribes: 1,
		},
		{
			name: "validation describe error fails fast", cfg: clusterSettings(), events: featureOnly(), wantBatches: 1,
			script:        behaviour{describeFault: invalid()},
			wantErr:       []string{"describe statement", codeValidation},
			wantDescribes: 1,
		},
	}
}

func deadlineRows() []statementCase {
	return []statementCase{
		{
			name:        "describe errors until the deadline",
			events:      featureOnly(),
			wantBatches: 1,
			cfg: &settings{
				Cluster:  fixtures.MyCluster,
				Database: fixtures.DatabaseAnalytics,
				Timeout:  shortTimeout,
				// The pause is longer than the deadline: the one error that was seen is the last one.
				Poll: time.Hour,
			},
			script: behaviour{describeFault: throttling()},
			wantErr: []string{
				didNotComplete,
				lastDescribe + ": operation error Redshift Data: DescribeStatement",
			},
			wantErrIs:     context.DeadlineExceeded,
			wantCancelled: firstID(),
		},
		{
			name: "timeout then cancelled", events: featureOnly(), wantBatches: 1,
			cfg: &settings{Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Timeout: shortTimeout},
			script: behaviour{
				statuses: []string{statusStarted}, afterCancel: []string{statusStarted, statusAborted},
			},
			wantErr:       []string{didNotComplete},
			wantErrIs:     context.DeadlineExceeded,
			wantCancelled: firstID(),
		},
		{
			name:        "deadline during a long poll is reported once",
			events:      featureOnly(),
			wantBatches: 1,
			cfg: &settings{
				Cluster:  fixtures.MyCluster,
				Database: fixtures.DatabaseAnalytics,
				Timeout:  shortTimeout,
			},
			script:        behaviour{longPoll: true},
			wantErr:       []string{didNotComplete},
			wantNotErr:    []string{lastDescribe},
			wantErrIs:     context.DeadlineExceeded,
			wantCancelled: firstID(),
		},
		{
			name: "timeout and cancel error", events: featureOnly(), wantBatches: 1,
			cfg: &settings{Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Timeout: shortTimeout},
			script: behaviour{
				statuses: []string{statusStarted},
				cancelFault: &apiFault{
					Code: codeDenied, Message: "cancel denied", Status: 400,
				},
			},
			wantErr:       []string{didNotComplete, "cancel statement: ", "cancel denied"},
			wantErrIs:     context.DeadlineExceeded,
			wantCancelled: firstID(),
		},
		{
			name: "timeout then finished while cancelling", events: featureOnly(), wantBatches: 1,
			cfg: &settings{Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Timeout: shortTimeout},
			script: behaviour{
				statuses:    []string{statusStarted},
				afterCancel: []string{statusStarted, statusStarted, statusFinished},
			},
			wantCancelled: firstID(),
		},
		{
			// Pauses of 0 or less mean the defaults (500ms and 10s): the statement is cancelled and ends at once.
			name: "default pauses", events: featureOnly(), wantBatches: 1, wantCancelled: firstID(),
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Poll: -1, CancelTimeout: -1,
				Timeout: shortTimeout,
			},
			script: behaviour{statuses: []string{statusStarted}, afterCancel: []string{statusFinished}},
		},
		{
			// Each transaction takes about 50ms, the export of its 10 transactions longer than the timeout of one.
			name: "the timeout is per transaction", events: bigFeatureEvents(60, statementBytesLimit/4),
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, AutoMigrate: true,
				Poll: 50 * shortPoll, Timeout: shortTimeout,
			},
			script:      behaviour{statuses: []string{statusStarted, statusFinished}},
			wantBatches: 11,
		},
		{
			name: "a timeout cancels the transaction", events: featureOnly(), wantBatches: 1,
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, AutoMigrate: true,
				Timeout: shortTimeout,
			},
			script:        behaviour{statuses: []string{statusStarted}, afterCancel: []string{statusAborted}},
			wantErr:       []string{didNotComplete},
			wantErrIs:     context.DeadlineExceeded,
			wantCancelled: firstID(),
		},
		{
			name: "context cancelled", events: featureOnly(), wantBatches: 1, cancelContext: true,
			cfg: &settings{
				Cluster: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics, Poll: time.Hour,
			},
			script:        behaviour{statuses: []string{statusStarted}, afterCancel: []string{statusAborted}},
			wantErr:       []string{didNotComplete},
			wantErrIs:     context.Canceled,
			wantCancelled: firstID(),
		},
	}
}

func TestExporter_Export_Statement(t *testing.T) {
	t.Parallel()

	tests := slices.Concat(outcomeRows(), deadlineRows())

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runStatementCase(t, &tt)
		})
	}
}

// runStatementCase exports the events of the row with a script for the statement and checks the outcome.
func runStatementCase(t *testing.T, tt *statementCase) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	script := tt.script
	if tt.cancelContext {
		script.onDescribe = cancel
	}

	fake := newFakeRedshift(t, &script)

	err := tt.cfg.exporter(fake.url).Export(logctx.With(ctx, slog.New(slog.DiscardHandler)), tt.events)

	if len(tt.wantErr) == 0 {
		require.NoError(t, err)
	}

	for _, want := range tt.wantErr {
		require.ErrorContains(t, err, want)
	}

	for _, notWant := range tt.wantNotErr {
		assert.NotContains(t, err.Error(), notWant)
	}

	if tt.wantErrIs != nil {
		require.ErrorIs(t, err, tt.wantErrIs)
	}

	assert.Len(t, fake.batches(), tt.wantBatches)
	assert.Equal(t, tt.wantCancelled, fake.idsOf(targetCancel))

	if tt.wantDescribes > 0 {
		assert.Len(t, fake.idsOf(targetDescribe), tt.wantDescribes)
	}

	assertDescribeWait(t, fake, tt.wantWaitSecond)
}

// assertDescribeWait checks the wait seconds of the first Describe call, when a wait is wanted.
func assertDescribeWait(t *testing.T, fake *fakeRedshift, wantWaitSecond int) {
	t.Helper()

	if wantWaitSecond <= 0 {
		return
	}

	for _, c := range fake.calls() {
		if c.Target == targetDescribe {
			require.NotNil(t, c.WaitSeconds)
			assert.Equal(t, wantWaitSecond, *c.WaitSeconds)

			break
		}
	}
}

func secretARN() string {
	return testsecret.Decode("YXJuOmF3czpzZWNyZXRzbWFuYWdlcjp1cy1lYXN0LTE6MTIzNDU2Nzg5MDEyOnNlY3JldDpnb2Zm")
}

func secretUser() string {
	return testsecret.Decode("c2VjcmV0LXVzZXI=")
}

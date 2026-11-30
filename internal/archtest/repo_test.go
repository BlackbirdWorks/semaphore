package archtest_test

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/archtest"
)

// groupNext marks the assertions that are still to be removed: each is optional behaviour of an own port that gets a
// method of the port in the next pull requests of the issue #226. The list only shrinks: an entry that matches no
// assertion fails the test.
const groupNext = "to remove in the next pull request"

// reasonNext is the reason of every entry of groupNext.
const reasonNext = "optional behaviour of an own port, found by assertion: it becomes a method of the port"

// keptAssertions are the assertions that a standard-library or third-party contract requires.
func keptAssertions() []archtest.Allowed {
	const (
		unwrap = "the error contract of the standard library: a joined error exposes Unwrap() []error, and errors " +
			"has no helper that lists its leaves"
		unwrapOne = "the error contract of the standard library: a wrapper exposes Unwrap() error; the chain is " +
			"walked layer by layer on purpose"
	)

	kept := []archtest.Allowed{
		{
			File: "cmd/cli/publish/publish.go", Func: "leaves", Type: typeUnwrapAll,
			Group: archtest.GroupKept, Reason: unwrap,
		},
		{
			File: "cmd/cli/publish/publish.go", Func: "leaves", Type: "interface{Unwrap() error}",
			Group: archtest.GroupKept, Reason: unwrapOne,
		},
		{
			File: "controlplane/flagcheck/flagcheck.go", Func: "walk", Type: typeUnwrapAll,
			Group: archtest.GroupKept, Reason: unwrap,
		},
		{
			File: "controlplane/flagcheck/flagcheck.go", Func: "walk", Type: "interface{Unwrap() error}",
			Group: archtest.GroupKept, Reason: unwrapOne,
		},
		{
			File: "controlplane/s3publish/verify.go", Func: "flatten", Type: typeUnwrapAll,
			Group: archtest.GroupKept, Reason: unwrap,
		},
		{
			File: "internal/connection/credentials.go", Func: "newRedacted", Type: "interface{Invalidate()}",
			Group: archtest.GroupKept,
			Reason: "the AWS SDK offers Invalidate only on its credentials cache, and a provider is any " +
				"aws.CredentialsProvider (a third-party contract)",
		},
		{
			File: "modules/core/segment/valkeysegment/provider.go", Func: "New",
			Type: "interface{Mode() valkey.ClientMode}", Group: archtest.GroupKept,
			Reason: "the valkey client reports its mode only when the dialled client does (a third-party contract)",
		},
		{
			File:   exporterFile,
			Func:   exporterFunc,
			Type:   "exporter.DeprecatedExporterV1",
			Group:  archtest.GroupKept,
			Reason: exporterGenerations,
		},
		{
			File:   exporterFile,
			Func:   exporterFunc,
			Type:   "exporter.DeprecatedExporterV2",
			Group:  archtest.GroupKept,
			Reason: exporterGenerations,
		},
		{
			File: exporterFile, Func: exporterFunc, Type: "exporter.Exporter",
			Group: archtest.GroupKept, Reason: exporterGenerations,
		},
	}

	for _, typ := range []string{
		"retriever.InitializableRetrieverLegacy", "retriever.InitializableRetriever",
		"retriever.InitializableRetrieverWithFlagset", "retriever.CommonInitializableRetriever",
		"retriever.FormatHinter",
	} {
		kept = append(kept, archtest.Allowed{
			File: "retriever/managed.go", Func: "Adapt", Type: typ, Group: archtest.GroupKept, Reason: retrieverGenerations,
		})
	}

	return kept
}

// retrieverGenerations is why the type switch on the retriever is not a capability lookup.
const retrieverGenerations = "the retriever contract has three generations of Init behind the one-method port, which " +
	"user code implements: a dispatch on the version, made once by retriever.Adapt, not an optional capability"

// exporterGenerations is why the type switch on the exporter is not a capability lookup.
const (
	exporterFile  = "exporter/data_exporter.go"
	exporterFunc  = "dataExporterImpl.sendEvents"
	typeUnwrapAll = "interface{Unwrap() []error}"
)

const exporterGenerations = "the exporter contract has three generations behind the union type CommonExporter: a " +
	"dispatch on the version, not an optional capability"

// nextAssertions is "file|function|type" of each assertion of groupNext, one per line, with "|count" when the function
// asserts the type more than once.
const nextAssertions = `
	cmd/relayproxy/api/routes.go|Server.addProbeRoutes|service.Probes
	cmd/relayproxy/corehttp/configmetrics.go|ConfigCollector.collectWork|corehttp.WorkSource
	cmd/relayproxy/events/managed.go|newManaged|exporter.AsyncManager[events.Event]
	cmd/relayproxy/events/managed.go|managed.managerDropped|exporter.DroppedEventsCounter
	cmd/relayproxy/events/managed.go|managed.finalize|exporter.DroppedEventsCounter
	cmd/relayproxy/events/managed.go|managed.release|io.Closer
	cmd/relayproxy/handler/ofrep/evaluate.go|EvaluateCtrl.Evaluate|service.ValueEncoder
	cmd/relayproxy/handler/ofrep/evaluate.go|EvaluateCtrl.bulkFlags|service.ValueEncoder
	cmd/relayproxy/handler/ofrep/evaluate.go|EvaluateCtrl.bulkFlags|service.OrderedEvaluator
	cmd/relayproxy/handler/ofrep/evaluate.go|EvaluateCtrl.bulkFlagsSorted|service.ValueEncoder
	cmd/relayproxy/handler/ofrep/evaluate.go|EvaluateCtrl.behind|service.ConfigVersioned
	cmd/relayproxy/handler/ofrep/evaluate.go|EvaluateCtrl.checkControlPlane|service.Refresher
	cmd/relayproxy/handler/ofrep/pretag.go|EvaluateCtrl.bulkKey|service.EvaluationTagger
	cmd/relayproxy/handler/semaphore/all_flags.go|AllFlags.Handler|service.ValueEncoder
	cmd/relayproxy/handler/semaphore/collect_eval_data.go|CollectEvalData.Handle|service.EventAcceptor
	cmd/relayproxy/handler/semaphore/collect_eval_data.go|collectTrackingEvent|service.EventAcceptor
	cmd/relayproxy/handler/semaphore/collect_eval_data.go|collectFeatureEvent|service.EventAcceptor
	cmd/relayproxy/handler/semaphore/collect_eval_data.go|newPublicFilter|service.PublicScope
	cmd/relayproxy/handler/semaphore/flag_change.go|FlagChangeAPICtrl.Handle|service.FlagChanger
	cmd/relayproxy/handler/semaphore/flag_change.go|FlagChangeAPICtrl.Handle|service.FlagChangeTagger
	cmd/relayproxy/handler/semaphore/flag_change.go|FlagChangeAPICtrl.Handle|service.FlagChangeBodier
	cmd/relayproxy/handler/semaphore/flag_configuration.go|FlagConfigurationAPICtrl.Handle|service.ConfigTagger
	cmd/relayproxy/handler/semaphore/flag_configuration.go|FlagConfigurationAPICtrl.Handle|service.SegmentUser
	cmd/relayproxy/handler/semaphore/flag_configuration.go|storedConfiguration|service.ConfigBodier
	cmd/relayproxy/handler/semaphore/flag_eval.go|FlagEval.Handler|service.ValueEncoder
	cmd/relayproxy/handler/semaphore/retriever_refresh.go|ForceFlagsRefresh.Handle|service.Refresher
	cmd/relayproxy/handler/semaphore/retriever_refresh.go|ForceFlagsRefresh.Handle|service.RefreshUnsupported
	cmd/relayproxy/handler/semaphore/sse_flag_change.go|SSEFlagChange.state|service.ConfigVersioned
	cmd/relayproxy/segmentstore/connections.go|lazyBinding.Health|segment.HealthReporter
	internal/connection/factory.go|Factory.prepare|connection.awsBacked
	internal/connection/factory.go|Factory.config|connection.awsBacked
	internal/loadtest/cmd/soak/soakapp/soak.go|soakTarget.FlagsPerCall|loadtest.Weighted
	internal/loadtest/soak.go|flagsPerCall|loadtest.Weighted
	internal/manifestreader/statedir/fs.go|isExclusive|statedir.exclusiveRoot
	internal/manifestreader/statedir/store.go|refuseLocked|statedir.unlinkHeldRoot
	internal/manifestreader/statedir/store.go|Store.noteParentSync|statedir.parentSyncReporter
	internal/manifestreader/storetest/cases.go|waitBound|interface{waitBound() time.Duration}
	modules/core/flagdef/segment_eval.go|queryContext.answersWhenEnded|segment.EndedContextProvider
	modules/core/flagdef/segment_eval.go|queryContext.callProvider|segment.StaleReporter
	modules/core/segment/lifecycle.go|HasAtomicExistence|segment.AtomicExistencer
	modules/core/segment/redissegment/provider.go|checkContextTimeout|redissegment.nodeOptions
	modules/core/segment/redissegment/provider.go|checkContextTimeout|redissegment.clusterOptions
	modules/core/segment/redissegment/provider.go|New|redissegment.txClient
	modules/core/segment/redissegment/provider.go|New|redissegment.clusterOptions
	modules/core/segment/redissegment/snapshot.go|Provider.primaryOf|redissegment.masterFinder
	modules/core/segment/resolver/resolver.go|Resolver.Health|segment.HealthReporter
	modules/core/segment/resolver/resolver.go|Resolver.Init|segment.Initializer
	modules/core/segment/resolver/resolver.go|Resolver.Exists|segment.Existencer
	modules/core/segment/resolver/resolver.go|Resolver.Shutdown|segment.Shutdowner
	modules/core/segment/resolver/resolver.go|Resolver.confirmNotLoaded|segment.Existencer
	modules/core/segment/segmenttest/segmenttest.go|prepare|segment.Shutdowner
	notifier/describe.go|internal|notifier.Wrapper
	variation.go|GoFeatureFlag.queueEvents|exporter.AsyncManager[*exporter.FeatureEvent]
	variation.go|GoFeatureFlag.DroppedEvents|exporter.DroppedEventsCounter|2
`

const (
	tagDocker = "docker"
	tagBench  = "bench"
	goosWin   = "windows"
)

// repositoryBuilds are the builds that the scan covers. The first is type-checked in full; each other build is only
// parsed, for the files that the earlier ones did not see: the files of another operating system, and those behind a
// tag or its negation (see "Limits of the check" in docs/dev/architecture.md).
func repositoryBuilds() []archtest.Build {
	return []archtest.Build{
		{Tags: []string{tagDocker, tagBench}},
		{GOOS: goosWin, Tags: []string{tagDocker, tagBench}},
		{GOOS: "js", GOARCH: "wasm"},
		{},
		{Tags: []string{"race"}},
		{Tags: []string{"race", tagDocker, tagBench}},
		{Tags: []string{"pgo"}},
	}
}

// allowedAssertions is the data of the check: the assertions to an interface that non-test code keeps, each with its
// reason.
func allowedAssertions(t *testing.T) []archtest.Allowed {
	t.Helper()

	allowed := keptAssertions()

	for line := range strings.SplitSeq(strings.TrimSpace(nextAssertions), "\n") {
		parts := strings.Split(strings.TrimSpace(line), "|")
		require.GreaterOrEqual(t, len(parts), 3, line)
		require.LessOrEqual(t, len(parts), 4, line)

		count := 0

		if len(parts) == 4 {
			var err error

			count, err = strconv.Atoi(parts[3])
			require.NoError(t, err, line)
		}

		allowed = append(allowed, archtest.Allowed{
			File: parts[0], Func: parts[1], Type: parts[2], Group: groupNext, Reason: reasonNext, Count: count,
		})
	}

	return allowed
}

// TestCheckAssertions_Repository fails when non-test code of the repository asserts a value to an inline interface, or
// asserts a value of one of its own ports to another interface, and the assertion is not in the allow-list.
func TestCheckAssertions_Repository(t *testing.T) {
	t.Parallel()

	findings, err := archtest.CheckAssertions(
		context.Background(),
		"../..",
		repositoryBuilds(),
		allowedAssertions(t),
	)
	require.NoError(t, err)

	for _, finding := range findings {
		assert.Fail(t, finding.String())
	}
}

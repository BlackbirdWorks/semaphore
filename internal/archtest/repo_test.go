package archtest_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/archtest"
)

// groupNext marks the assertions that are still to be removed: each is optional behaviour of an own port that gets a
// method of the port in the next pull requests of the issue #226. The list only shrinks: an entry that matches no
// assertion fails the test.
const groupNext = "to remove in the next pull request"

// allowedAssertions is the data of the check: the assertions to an interface that non-test code keeps, each with its
// reason. The group GroupKept holds the ones that a standard-library or third-party contract requires.
func allowedAssertions() []archtest.Allowed {
	return []archtest.Allowed{
		{File: "cmd/cli/evaluate/evaluate_cmd.go", Func: "tryInitializeStandard", Type: "retriever.InitializableRetriever", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/cli/evaluate/evaluate_cmd.go", Func: "tryInitializeWithFlagset", Type: "retriever.InitializableRetrieverWithFlagset", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/cli/publish/publish.go", Func: "leaves", Type: "interface{Unwrap() []error}", Group: archtest.GroupKept, Reason: "the error contract of the standard library: a joined error exposes Unwrap() []error, and errors has no helper that lists its leaves"},
		{File: "cmd/cli/publish/publish.go", Func: "leaves", Type: "interface{Unwrap() error}", Group: archtest.GroupKept, Reason: "the error contract of the standard library: a joined error exposes Unwrap() []error, and errors has no helper that lists its leaves"},
		{File: "cmd/relayproxy/api/routes.go", Func: "Server.addProbeRoutes", Type: "service.Probes", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/corehttp/configmetrics.go", Func: "ConfigCollector.collectWork", Type: "corehttp.WorkSource", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/events/managed.go", Func: "newManaged", Type: "exporter.AsyncManager[events.Event]", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/events/managed.go", Func: "managed.managerDropped", Type: "exporter.DroppedEventsCounter", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/events/managed.go", Func: "managed.finalize", Type: "exporter.DroppedEventsCounter", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/events/managed.go", Func: "managed.release", Type: "io.Closer", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/ofrep/evaluate.go", Func: "EvaluateCtrl.Evaluate", Type: "service.ValueEncoder", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/ofrep/evaluate.go", Func: "EvaluateCtrl.bulkFlags", Type: "service.ValueEncoder", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/ofrep/evaluate.go", Func: "EvaluateCtrl.bulkFlags", Type: "service.OrderedEvaluator", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/ofrep/evaluate.go", Func: "EvaluateCtrl.bulkFlagsSorted", Type: "service.ValueEncoder", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/ofrep/evaluate.go", Func: "EvaluateCtrl.behind", Type: "service.ConfigVersioned", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/ofrep/evaluate.go", Func: "EvaluateCtrl.checkControlPlane", Type: "service.Refresher", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/ofrep/pretag.go", Func: "EvaluateCtrl.bulkKey", Type: "service.EvaluationTagger", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/all_flags.go", Func: "AllFlags.Handler", Type: "service.ValueEncoder", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/collect_eval_data.go", Func: "CollectEvalData.Handle", Type: "service.EventAcceptor", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/collect_eval_data.go", Func: "collectTrackingEvent", Type: "service.EventAcceptor", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/collect_eval_data.go", Func: "collectFeatureEvent", Type: "service.EventAcceptor", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/collect_eval_data.go", Func: "newPublicFilter", Type: "service.PublicScope", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/flag_change.go", Func: "FlagChangeAPICtrl.Handle", Type: "service.FlagChanger", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/flag_change.go", Func: "FlagChangeAPICtrl.Handle", Type: "service.FlagChangeTagger", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/flag_change.go", Func: "FlagChangeAPICtrl.Handle", Type: "service.FlagChangeBodier", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/flag_configuration.go", Func: "FlagConfigurationAPICtrl.Handle", Type: "service.ConfigTagger", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/flag_configuration.go", Func: "FlagConfigurationAPICtrl.Handle", Type: "service.SegmentUser", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/flag_configuration.go", Func: "storedConfiguration", Type: "service.ConfigBodier", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/flag_eval.go", Func: "FlagEval.Handler", Type: "service.ValueEncoder", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/retriever_refresh.go", Func: "ForceFlagsRefresh.Handle", Type: "service.Refresher", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/retriever_refresh.go", Func: "ForceFlagsRefresh.Handle", Type: "service.RefreshUnsupported", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/handler/semaphore/sse_flag_change.go", Func: "SSEFlagChange.state", Type: "service.ConfigVersioned", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "cmd/relayproxy/segmentstore/connections.go", Func: "lazyBinding.Health", Type: "segment.HealthReporter", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "controlplane/flagcheck/flagcheck.go", Func: "walk", Type: "interface{Unwrap() []error}", Group: archtest.GroupKept, Reason: "the error contract of the standard library: a joined error exposes Unwrap() []error, and errors has no helper that lists its leaves"},
		{File: "controlplane/flagcheck/flagcheck.go", Func: "walk", Type: "interface{Unwrap() error}", Group: archtest.GroupKept, Reason: "the error contract of the standard library: a joined error exposes Unwrap() []error, and errors has no helper that lists its leaves"},
		{File: "controlplane/s3publish/verify.go", Func: "flatten", Type: "interface{Unwrap() []error}", Group: archtest.GroupKept, Reason: "the error contract of the standard library: a joined error exposes Unwrap() []error, and errors has no helper that lists its leaves"},
		{File: "exporter/data_exporter.go", Func: "dataExporterImpl.sendEvents", Type: "exporter.DeprecatedExporterV1", Group: archtest.GroupKept, Reason: "the exporter contract has three generations (DeprecatedExporterV1, V2, Exporter) behind the union type CommonExporter: a dispatch on the version, not an optional capability"},
		{File: "exporter/data_exporter.go", Func: "dataExporterImpl.sendEvents", Type: "exporter.DeprecatedExporterV2", Group: archtest.GroupKept, Reason: "the exporter contract has three generations (DeprecatedExporterV1, V2, Exporter) behind the union type CommonExporter: a dispatch on the version, not an optional capability"},
		{File: "exporter/data_exporter.go", Func: "dataExporterImpl.sendEvents", Type: "exporter.Exporter", Group: archtest.GroupKept, Reason: "the exporter contract has three generations (DeprecatedExporterV1, V2, Exporter) behind the union type CommonExporter: a dispatch on the version, not an optional capability"},
		{File: "internal/connection/credentials.go", Func: "newRedacted", Type: "interface{Invalidate()}", Group: archtest.GroupKept, Reason: "the AWS SDK offers Invalidate only on its credentials cache, and a provider is any aws.CredentialsProvider (a third-party contract)"},
		{File: "internal/connection/factory.go", Func: "Factory.prepare", Type: "connection.awsBacked", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "internal/connection/factory.go", Func: "Factory.config", Type: "connection.awsBacked", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "internal/loadtest/cmd/soak/soakapp/soak.go", Func: "soakTarget.FlagsPerCall", Type: "loadtest.Weighted", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "internal/loadtest/soak.go", Func: "flagsPerCall", Type: "loadtest.Weighted", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "internal/manifestreader/statedir/fs.go", Func: "isExclusive", Type: "statedir.exclusiveRoot", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "internal/manifestreader/statedir/store.go", Func: "refuseLocked", Type: "statedir.unlinkHeldRoot", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "internal/manifestreader/statedir/store.go", Func: "Store.noteParentSync", Type: "statedir.parentSyncReporter", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "internal/manifestreader/storetest/cases.go", Func: "waitBound", Type: "interface{waitBound() time.Duration}", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/flagdef/segment_eval.go", Func: "queryContext.answersWhenEnded", Type: "segment.EndedContextProvider", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/flagdef/segment_eval.go", Func: "queryContext.callProvider", Type: "segment.StaleReporter", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/lifecycle.go", Func: "HasAtomicExistence", Type: "segment.AtomicExistencer", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/redissegment/provider.go", Func: "checkContextTimeout", Type: "redissegment.nodeOptions", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/redissegment/provider.go", Func: "checkContextTimeout", Type: "redissegment.clusterOptions", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/redissegment/provider.go", Func: "New", Type: "redissegment.txClient", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/redissegment/provider.go", Func: "New", Type: "redissegment.clusterOptions", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/redissegment/snapshot.go", Func: "Provider.primaryOf", Type: "redissegment.masterFinder", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/resolver/resolver.go", Func: "Resolver.Health", Type: "segment.HealthReporter", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/resolver/resolver.go", Func: "Resolver.Init", Type: "segment.Initializer", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/resolver/resolver.go", Func: "Resolver.Exists", Type: "segment.Existencer", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/resolver/resolver.go", Func: "Resolver.Shutdown", Type: "segment.Shutdowner", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/resolver/resolver.go", Func: "Resolver.confirmNotLoaded", Type: "segment.Existencer", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/segmenttest/segmenttest.go", Func: "prepare", Type: "segment.Shutdowner", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "modules/core/segment/valkeysegment/provider.go", Func: "New", Type: "interface{Mode() valkey.ClientMode}", Group: archtest.GroupKept, Reason: "valkey.Client has no Mode: the client reports its mode only when the dialled client does (a third-party contract)"},
		{File: "notifier/describe.go", Func: "internal", Type: "notifier.Wrapper", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "retriever/manager.go", Func: "Manager.Shutdown", Type: "retriever.CommonInitializableRetriever", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "retriever/manager.go", Func: "Manager.tryInitializeLegacy", Type: "retriever.InitializableRetrieverLegacy", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "retriever/manager.go", Func: "Manager.tryInitializeStandard", Type: "retriever.InitializableRetriever", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "retriever/manager.go", Func: "Manager.tryInitializeWithFlagset", Type: "retriever.InitializableRetrieverWithFlagset", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "retriever/manager.go", Func: "retrieve", Type: "retriever.CommonInitializableRetriever", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "retriever/manager.go", Func: "getOutputFormat", Type: "retriever.FormatHinter", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "variation.go", Func: "GoFeatureFlag.queueEvents", Type: "exporter.AsyncManager[*exporter.FeatureEvent]", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
		{File: "variation.go", Func: "GoFeatureFlag.DroppedEvents", Type: "exporter.DroppedEventsCounter", Group: groupNext, Reason: "optional behaviour of an own port, found by assertion: it becomes a method of the port"},
	}
}

// TestCheckAssertions_Repository fails when non-test code of the repository asserts a value to an inline interface, or
// asserts a value of one of its own ports to another interface, and the assertion is not in the allow-list.
func TestCheckAssertions_Repository(t *testing.T) {
	t.Parallel()

	findings, err := archtest.CheckAssertions("../..", []string{"docker", "bench"}, allowedAssertions())
	assert.NoError(t, err)

	for _, finding := range findings {
		assert.Fail(t, finding.String())
	}
}

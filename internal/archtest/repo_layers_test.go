package archtest_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/archtest"
)

// The layers of the repository, from the inside out.
const (
	layerPkgs        archtest.Layer = "pkgs"
	layerDomain      archtest.Layer = "domain"
	layerPort        archtest.Layer = "ports"
	layerCore        archtest.Layer = "core"
	layerSupport     archtest.Layer = "support"
	layerAdapter     archtest.Layer = "adapters"
	layerApp         archtest.Layer = "app"
	layerTestSupport archtest.Layer = "testsupport"
)

// repositoryLayers is the architecture of the repository as data (see "Layers" in docs/dev/architecture.md).
//
//   - pkgs: shared code that knows nothing of the application.
//   - domain: flag definitions, evaluation, contexts, the segment model, the rules engine.
//   - port: the interfaces that the core owns (retriever, exporter, notifier, the change source of the relay).
//   - core: what the engine and the relay do with the domain and the ports: cache, flag state, flag data, the
//     control-plane documents. It never names an adapter.
//   - support: helpers that several adapters share and that name no adapter.
//   - adapter: one implementation of a port (a store, an exporter, a notifier, a retriever, a segment provider, the
//     HTTP side). An adapter never imports another; the units are the packages below the port.
//   - app: the binaries and what wires the core to the adapters.
//   - testsupport: doubles, conformance suites and the tools that run against the whole system.
func repositoryLayers() *archtest.LayerSpec {
	return &archtest.LayerSpec{
		Allowed: map[archtest.Layer][]archtest.Layer{
			layerPkgs:    {},
			layerDomain:  {layerPkgs},
			layerPort:    {layerPkgs, layerDomain},
			layerCore:    {layerPkgs, layerDomain, layerPort, layerSupport},
			layerSupport: {layerPkgs, layerDomain, layerPort},
			layerAdapter: {layerPkgs, layerDomain, layerPort, layerCore, layerSupport},
			layerApp: {
				layerPkgs, layerDomain, layerPort, layerCore, layerSupport, layerAdapter,
			},
			layerTestSupport: {
				layerPkgs, layerDomain, layerPort, layerCore, layerSupport, layerAdapter, layerApp,
			},
		},
		SameUnit: layerAdapter,
		Rules:    repositoryRules(),
	}
}

// The packages that several entries of the tables name.
const (
	pkgRetriever    = "retriever"
	pkgRedis        = "modules/core/segment/redissegment"
	pkgValkey       = "modules/core/segment/valkeysegment"
	pkgPolling      = "cmd/relayproxy/flagsource/polling"
	pkgBootstrap    = "cmd/relayproxy/bootstrap"
	pkgMetric       = "cmd/relayproxy/metric"
	pkgStores       = "internal/manifestreader"
	pkgFileExporter = "exporter/fileexporter"
)

// The adapters that are one unit of several packages.
const (
	unitStores    = "stores"
	unitRelayHTTP = "relay-http"
)

func repositoryRules() []archtest.LayerRule {
	return []archtest.LayerRule{
		// testsupport comes first: a double or a tool is not what its directory says
		{Path: "testhelpers/...", Layer: layerTestSupport},
		{Path: "modules/core/testhelpers/...", Layer: layerTestSupport},
		{Path: "modules/core/segment/segmenttest/...", Layer: layerTestSupport},
		{Path: "modules/core/segment/segmentadmin/admintest", Layer: layerTestSupport},
		{Path: "internal/manifestreader/storetest", Layer: layerTestSupport},
		{Path: "internal/archtest", Layer: layerTestSupport},
		{Path: "internal/docstest", Layer: layerTestSupport},
		{Path: "internal/fleet", Layer: layerTestSupport},
		{Path: "internal/loadtest/...", Layer: layerTestSupport},
		{Path: "internal/testproxy", Layer: layerTestSupport},
		{Path: "cmd/relayproxy/testdata/...", Layer: layerTestSupport},
		{Path: "openfeature/...", Layer: layerTestSupport},

		{Path: "pkgs/...", Layer: layerPkgs},

		{Path: "modules/core/segment", Layer: layerDomain},
		{Path: "modules/core/clock", Layer: layerDomain},
		{Path: "modules/core/dto", Layer: layerDomain},
		{Path: "modules/core/evalcore", Layer: layerDomain},
		{Path: "modules/core/evaluation", Layer: layerDomain},
		{Path: "modules/core/ffcontext", Layer: layerDomain},
		{Path: "modules/core/flagdef/...", Layer: layerDomain},
		{Path: "modules/core/internalerror", Layer: layerDomain},
		{Path: "modules/core/legacy", Layer: layerDomain},
		{Path: "modules/core/model", Layer: layerDomain},
		{Path: "ffcontext", Layer: layerDomain},
		{Path: "model/...", Layer: layerDomain},
		{Path: "controlplane", Layer: layerDomain},
		{Path: "rules/...", Layer: layerDomain},

		{Path: pkgRetriever, Layer: layerPort},
		{Path: "exporter", Layer: layerPort},
		{Path: "notifier", Layer: layerPort},
		{Path: "cmd/relayproxy/flagsource", Layer: layerPort},

		{Path: "retriever/shared", Layer: layerSupport},
		{Path: "cmdhelpers/cmdlog", Layer: layerSupport},
		{Path: "cmdhelpers/buildinfo", Layer: layerSupport},
		{Path: "cmdhelpers/err", Layer: layerSupport},
		{Path: "cmdhelpers/api/middleware", Layer: layerSupport},
		{Path: "internal/connection/internal/...", Layer: layerSupport},
		{Path: "internal/manifestreader/internal/...", Layer: layerSupport},
		{Path: "internal/manifestreader/ambientauth", Layer: layerSupport},

		{Path: "retriever/...", Layer: layerAdapter, PerChild: true},
		{Path: "exporter/...", Layer: layerAdapter, PerChild: true},
		{Path: "notifier/...", Layer: layerAdapter, PerChild: true},
		{Path: pkgRedis, Layer: layerAdapter},
		{Path: pkgValkey, Layer: layerAdapter},
		{Path: "internal/manifestreader/...", Layer: layerAdapter, Unit: unitStores},
		{Path: "internal/connection/...", Layer: layerAdapter, Unit: unitStores},
		{Path: "internal/ratelimit", Layer: layerAdapter, Unit: unitStores},
		{Path: "internal/eventaccel", Layer: layerAdapter},
		{Path: pkgPolling, Layer: layerAdapter},
		{Path: "cmd/relayproxy/events/kafka", Layer: layerAdapter},
		{Path: "cmd/relayproxy/handler/...", Layer: layerAdapter, Unit: unitRelayHTTP},
		{Path: "cmd/relayproxy/api/...", Layer: layerAdapter, Unit: unitRelayHTTP},
		{Path: "cmd/relayproxy/tlscert", Layer: layerAdapter, Unit: unitRelayHTTP},

		{Path: ".", Layer: layerCore},
		{Path: "controlplane/...", Layer: layerCore},
		{Path: "internal/cache", Layer: layerCore},
		{Path: "internal/flagstate", Layer: layerCore},
		{Path: "internal/notification", Layer: layerCore},
		{Path: "internal/folderloader", Layer: layerCore},
		{Path: "internal/schemadoc", Layer: layerCore},
		{Path: "modules/core/segment/...", Layer: layerCore},
		{Path: "cmd/relayproxy/flagdata", Layer: layerCore},
		{Path: "cmd/relayproxy/flagruntime/...", Layer: layerCore},
		{Path: pkgBootstrap, Layer: layerCore},
		{Path: "cmd/relayproxy/service/...", Layer: layerCore},
		{Path: "cmd/relayproxy/model", Layer: layerCore},
		{Path: "cmd/relayproxy/helper", Layer: layerCore},
		{Path: pkgMetric, Layer: layerCore},
		{Path: "cmd/relayproxy/configsync", Layer: layerCore},
		{Path: "cmd/relayproxy/modeldocs", Layer: layerCore},
		{Path: "cmd/relayproxy/segmentobs", Layer: layerCore},
		{Path: "cmdhelpers/configfile", Layer: layerCore},
		{Path: "cmdhelpers/manifest/...", Layer: layerCore},

		{Path: "cmd/...", Layer: layerApp},
		{Path: "cmdhelpers/...", Layer: layerApp},
	}
}

// keptImports are the imports that go against the direction and are let through until the step of the issue #226 that
// fixes them. Each reason says what removes the entry. The list only shrinks: a new violation is not added here.
func keptImports() []archtest.AllowedImport {
	const (
		oneStorePackage = "the stores of the flag set files are one package today (internal/manifestreader); the step " +
			"'one package per adapter' splits it, and the consumer then names the port"
		configNamesAdapters = "the bootstrap file holds the option types of the adapters it configures; the step 'one " +
			"package per adapter' gives each adapter its own options package, and the bootstrap stops naming them"
		metricsNameAdapters = "the metrics read the counters of the adapters; the adapters publish them through the " +
			"port (stats) in the step 'one package per adapter', and the metrics stop naming the adapter"
		sharedExporterBase = "the file based exporters share the file exporter, a sibling package; it moves to a " +
			"shared package of the exporters in the step 'one package per adapter'"
		redisTypes = "the valkey provider and the segment admin use the options, classes and key layout of the redis " +
			"provider; those types move to a shared package of the segment providers in the step 'one package per adapter'"
	)

	return []archtest.AllowedImport{
		{From: pkgPolling, To: pkgStores, Count: 4, Reason: oneStorePackage},
		{From: pkgPolling, To: "internal/ratelimit", Count: 3, Reason: oneStorePackage},
		{From: pkgBootstrap, To: "internal/connection", Reason: configNamesAdapters},
		{From: pkgBootstrap, To: pkgStores, Count: 2, Reason: configNamesAdapters},
		{From: pkgBootstrap, To: pkgRedis, Reason: configNamesAdapters},
		{From: pkgBootstrap, To: pkgValkey, Reason: configNamesAdapters},
		{From: pkgMetric, To: "internal/connection", Reason: metricsNameAdapters},
		{From: pkgMetric, To: "internal/eventaccel", Reason: metricsNameAdapters},
		{From: pkgMetric, To: pkgStores, Reason: metricsNameAdapters},
		{From: "exporter/azureexporter", To: pkgFileExporter, Reason: sharedExporterBase},
		{From: "exporter/gcstorageexporter", To: pkgFileExporter, Reason: sharedExporterBase},
		{From: "exporter/s3exporterv2", To: pkgFileExporter, Reason: sharedExporterBase},
		{
			From: "retriever/gitlabretriever",
			To:   "retriever/httpretriever",
			Reason: "the GitLab retriever wraps the HTTP retriever; the shared HTTP call moves to retriever/shared in " +
				"the step 'one package per adapter'",
		},
		{From: pkgValkey, To: pkgRedis, Count: 3, Reason: redisTypes},
		{From: "modules/core/segment/segmentadmin", To: pkgRedis, Count: 3, Reason: redisTypes},
		{
			From: ".",
			To:   "notifier/logsnotifier",
			Reason: "the engine adds the log notifier when none is configured; the default moves to the wiring in the " +
				"step 'one package per adapter'",
		},
		{
			From: pkgRetriever, To: "retriever/fileretriever",
			Reason: "the retriever manager builds the file retriever of the persistent flag configuration; the " +
				"manager takes the retriever from its caller in the step 'one package per adapter'",
		},
		{
			From: pkgRetriever, To: "internal/cache",
			Reason: "the retriever manager decodes the files with the cache's converter; the converter moves to the " +
				"domain with the flag document model in the step 'one package per adapter'",
		},
	}
}

// TestCheckLayers_Repository fails when non-test code of the repository imports against the direction of the layers
// and the allow-list does not list the import, or when the allow-list lists an import that is gone.
func TestCheckLayers_Repository(t *testing.T) {
	t.Parallel()

	findings, err := archtest.CheckLayers(
		context.Background(),
		"../..",
		repositoryBuilds(),
		repositoryLayers(),
		keptImports(),
	)
	require.NoError(t, err)

	for _, finding := range findings {
		assert.Fail(t, finding.String())
	}
}

package archtest_test

import (
	"context"
	"os"
	"strings"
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
//     flagspec documents. It never names an adapter.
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
		// the tests of the two innermost layers may not pull an outer layer in
		TestLayers:  []archtest.Layer{layerPkgs, layerDomain},
		TestSupport: layerTestSupport,
		Rules:       repositoryRules(),
		// the core knows no cloud, database or queue client: an adapter package holds each one
		NoSDK:      []archtest.Layer{layerDomain, layerPort, layerCore},
		SDKModules: sdkModules(),
		// the two helpers of pkgs that hand an SDK type to their caller
		SDKPackages: []string{"pkgs/awsnotmodified", "pkgs/googlecreds"},
	}
}

// sdkModules are the client libraries of clouds, databases and queues that go.mod lists. A package that imports one
// of them is an adapter (or the application that wires it).
func sdkModules() []string {
	return []string{
		"github.com/redis/go-redis",
		pkgValkeyGo,
		"github.com/aws/aws-sdk-go-v2",
		"github.com/aws/aws-dax-go-v2",
		"github.com/aws/smithy-go",
		"cloud.google.com/go",
		"google.golang.org/api",
		"github.com/Azure/azure-sdk-for-go",
		"github.com/IBM/sarama",
		"github.com/jackc/pgx",
		"go.mongodb.org/mongo-driver/v2",
		"k8s.io/client-go",
		"k8s.io/apimachinery",
		"github.com/exaring/otelpgx",
		"github.com/xdg-go/scram",
		"google.golang.org/grpc",
		"github.com/atc0005/go-teams-notify",
	}
}

// The packages that several entries of the tables name.
const (
	pkgRetriever = "retriever"
	pkgRedis     = "modules/core/segment/redissegment"
	pkgValkey    = "modules/core/segment/valkeysegment"
	pkgRedisAdm  = "modules/core/segment/segmentadmin/redisadmin"
	pkgDynamo    = "modules/core/segment/dynamosegment"
	pkgValkeyAdm = "modules/core/segment/segmentadmin/valkeyadmin"
	pkgSegStore  = "internal/relay/segmentstore"
	pkgPolling   = "internal/relay/flagsource/polling"
	pkgBootstrap = "internal/relay/bootstrap"
	pkgMetric    = "internal/relay/metric"
	pkgCache     = "internal/cache"
	pkgObjStore  = "internal/relay/flagsource/objectstore"
	pkgValkeyGo  = "github.com/valkey-io/valkey-go"
)

// The adapters that are one unit of several packages.
const (
	unitRelayHTTP = "relay-http"
	// A segment provider and the dial package that builds its client for the relay are one adapter: the dial package
	// states the provider's own capabilities and error classes.
	unitRedisSegment  = "redis-segment"
	unitValkeySegment = "valkey-segment"
	unitDynamoSegment = "dynamodb-segment"
	unitDynamoWriter  = "dynamodb-segment-writer"
	// The admin store over valkey-go and the public writer adapter that is built on it are one adapter.
	unitValkeyAdmin = "valkey-segmentadmin"
	// The same for go-redis.
	unitRedisAdmin = "redis-segmentadmin"
)

func repositoryRules() []archtest.LayerRule {
	return []archtest.LayerRule{
		// testsupport comes first: a double or a tool is not what its directory says
		{Path: "testhelpers/...", Layer: layerTestSupport},
		{Path: "modules/core/testhelpers/...", Layer: layerTestSupport},
		{Path: "modules/core/segment/segmenttest/...", Layer: layerTestSupport},
		{Path: "modules/core/segment/segmentadmin/admintest", Layer: layerTestSupport},
		{Path: pkgSegStore + "/dialtest", Layer: layerTestSupport},
		{Path: pkgObjStore + "/storetest/...", Layer: layerTestSupport},
		{Path: pkgObjStore + "/azurestore/ambientauth", Layer: layerTestSupport},
		{Path: "internal/archtest", Layer: layerTestSupport},
		{Path: "internal/docstest", Layer: layerTestSupport},
		{Path: "internal/fleet", Layer: layerTestSupport},
		{Path: "internal/testsecret", Layer: layerTestSupport},
		{Path: "internal/jsoncompat", Layer: layerTestSupport},
		{Path: "internal/loadtest/...", Layer: layerTestSupport},
		{Path: "internal/testproxy", Layer: layerTestSupport},
		{Path: "internal/relay/testdata/...", Layer: layerTestSupport},
		{Path: "openfeature/...", Layer: layerTestSupport},

		{Path: "pkgs/...", Layer: layerPkgs},

		{Path: "internal/segseam", Layer: layerDomain},
		{Path: "internal/segbridge", Layer: layerDomain},
		{Path: "modules/core/segment", Layer: layerDomain},
		{Path: "modules/core/clock", Layer: layerDomain},
		{Path: "modules/core/dto", Layer: layerDomain},
		{Path: "modules/core/dto/internal/tomlgroups", Layer: layerDomain},
		{Path: "modules/core/evalcore", Layer: layerDomain},
		{Path: "modules/core/evaluation", Layer: layerDomain},
		{Path: "modules/core/ffcontext", Layer: layerDomain},
		{Path: "modules/core/flagdef/...", Layer: layerDomain},
		{Path: "modules/core/internalerror", Layer: layerDomain},
		{Path: "modules/core/legacy", Layer: layerDomain},
		{Path: "modules/core/model", Layer: layerDomain},
		{Path: "flagspec", Layer: layerDomain},
		{Path: "rules/...", Layer: layerDomain},

		{Path: pkgRetriever, Layer: layerPort},
		{Path: "exporter", Layer: layerPort},
		{Path: "notifier", Layer: layerPort},
		{Path: "internal/relay/flagsource", Layer: layerPort},
		{Path: pkgObjStore, Layer: layerPort},

		// the public segment writer is core code over its own store port (sdk/v1/segments/store); its adapter is built
		// on the admin store
		{Path: "sdk/v1/segments", Layer: layerCore},
		{Path: "internal/segmentpending", Layer: layerCore},
		{Path: "sdk/v1/segments/adapters/valkeystore", Layer: layerAdapter, Unit: unitValkeyAdmin},
		{Path: "sdk/v1/segments/adapters/redisstore", Layer: layerAdapter, Unit: unitRedisAdmin},
		{Path: "sdk/v1/segments/adapters/dynamodbstore", Layer: layerAdapter, Unit: unitDynamoWriter},

		// the shared core of the two segment writer adapters (go-redis and valkey-go): it is built on the admin store of
		// segmentadmin, so it is core code, and it names no client library; approved by the owner
		{Path: "sdk/v1/segments/adapters/internal/storecore", Layer: layerCore},

		// the public usage family (client, store port, key layout, Valkey adapter, test support): the exporter and the
		// ops API use it
		{Path: "sdk/...", Layer: layerSupport},
		{Path: "retriever/shared", Layer: layerSupport},
		{Path: "exporter/filebatch", Layer: layerSupport},
		{Path: "internal/usagekit/...", Layer: layerSupport},
		{Path: "exporter/usagefold", Layer: layerSupport},
		{Path: "exporter/kvusage", Layer: layerSupport},
		{Path: "internal/relay/requestlog", Layer: layerSupport},
		{Path: "internal/connection/internal/...", Layer: layerSupport},
		{Path: pkgObjStore + "/storekit/...", Layer: layerSupport},
		{Path: pkgObjStore + "/ratelimit", Layer: layerSupport},
		{Path: "modules/core/segment/redisproto", Layer: layerSupport},
		{Path: "modules/core/segment/dynamoproto", Layer: layerSupport},

		{Path: "retriever/...", Layer: layerAdapter, PerChild: true},
		{Path: "exporter/...", Layer: layerAdapter, PerChild: true},
		{Path: "notifier/...", Layer: layerAdapter, PerChild: true},
		{Path: pkgRedis, Layer: layerAdapter, Unit: unitRedisSegment},
		{Path: pkgSegStore + "/redisdial", Layer: layerAdapter, Unit: unitRedisSegment},
		{Path: pkgValkey, Layer: layerAdapter, Unit: unitValkeySegment},
		{Path: pkgSegStore + "/valkeydial", Layer: layerAdapter, Unit: unitValkeySegment},
		{Path: pkgDynamo, Layer: layerAdapter, Unit: unitDynamoSegment},
		{Path: pkgSegStore + "/dynamodial", Layer: layerAdapter, Unit: unitDynamoSegment},
		{Path: pkgRedisAdm, Layer: layerAdapter, Unit: unitRedisAdmin},
		{Path: pkgValkeyAdm, Layer: layerAdapter, Unit: unitValkeyAdmin},
		{Path: pkgObjStore + "/...", Layer: layerAdapter, PerChild: true},
		{Path: "internal/connection/...", Layer: layerAdapter},
		{Path: "internal/statedir", Layer: layerAdapter},
		{Path: "internal/eventaccel", Layer: layerAdapter},
		{Path: pkgPolling, Layer: layerAdapter},
		{Path: "internal/relay/events/kafka", Layer: layerAdapter},
		{Path: "internal/relay/handler/...", Layer: layerAdapter, Unit: unitRelayHTTP},
		{Path: "internal/relay/api/...", Layer: layerAdapter, Unit: unitRelayHTTP},
		{Path: "internal/relay/tlscert", Layer: layerAdapter, Unit: unitRelayHTTP},

		{Path: ".", Layer: layerCore},
		{Path: "flagspec/...", Layer: layerCore},
		{Path: "internal/cache", Layer: layerCore},
		{Path: "internal/cachestate", Layer: layerCore},
		{Path: "internal/retrievermanager", Layer: layerCore},
		{Path: "internal/flagstate", Layer: layerCore},
		{Path: "internal/notification", Layer: layerCore},
		{Path: "internal/folderloader", Layer: layerCore},
		{Path: "internal/schemadoc", Layer: layerCore},
		{Path: "modules/core/segment/...", Layer: layerCore},
		{Path: "internal/relay/flagdata", Layer: layerCore},
		{Path: "internal/relay/flagruntime/...", Layer: layerCore},
		{Path: pkgBootstrap, Layer: layerCore},
		{Path: "internal/relay/service/...", Layer: layerCore},
		{Path: "internal/relay/model", Layer: layerCore},
		{Path: "internal/relay/helper", Layer: layerCore},
		{Path: pkgMetric, Layer: layerCore},
		{Path: "internal/relay/configsync", Layer: layerCore},
		{Path: "internal/relay/modeldocs", Layer: layerCore},
		{Path: "internal/relay/segmentobs", Layer: layerCore},
		{Path: "internal/relay/segmentruntime", Layer: layerCore},
		// the connections of the segment stores: a core that knows no client library, one adapter package per kind
		{Path: pkgSegStore, Layer: layerCore},
		{Path: pkgSegStore + "/dialkit", Layer: layerCore},
		{Path: "internal/flagmanifest/...", Layer: layerCore},

		{Path: "cmd/...", Layer: layerApp},
		{Path: "examples/...", Layer: layerApp},
		{Path: "internal/relay/...", Layer: layerApp},
	}
}

// keptImports are the imports that go against the direction and are let through until the step of the issue #226 that
// fixes them. Each reason says what removes the entry. The list only shrinks: a new violation is not added here. It is
// empty now; the mechanism stays, and the stale check still fails an entry whose import is gone.
func keptImports() []archtest.AllowedImport {
	return []archtest.AllowedImport{}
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

// TestSDKModules_Companions fails when sdkModules lacks a companion library of a client (the types of the Kubernetes
// API, the PostgreSQL tracer, the SASL library of the Kafka client, gRPC), or lists a module that go.mod does not
// require: a stale name would let the real one through.
func TestSDKModules_Companions(t *testing.T) {
	t.Parallel()

	goMod, err := os.ReadFile("../../go.mod")
	require.NoError(t, err)

	for _, companion := range []string{
		"k8s.io/apimachinery", "github.com/exaring/otelpgx", "github.com/xdg-go/scram", "google.golang.org/grpc",
	} {
		assert.Contains(t, sdkModules(), companion)
	}

	for _, module := range sdkModules() {
		assert.Contains(t, string(goMod), "\t"+module, "go.mod requires "+module)
		assert.False(t, strings.HasSuffix(module, "/"), module)
	}
}

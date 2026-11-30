package archtest_test

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/archtest"
)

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

	return slices.Concat(kept, goRedisAssertions(), retrieverAssertions())
}

// goRedisAssertions are the lookups on the go-redis client types.
func goRedisAssertions() []archtest.Allowed {
	const (
		provider = "modules/core/segment/redissegment/provider.go"
		newFunc  = "New"
	)

	entry := func(file, fn, typ string) archtest.Allowed {
		return archtest.Allowed{File: file, Func: fn, Type: typ, Group: archtest.GroupKept, Reason: goRedisClients}
	}

	return []archtest.Allowed{
		entry(provider, "checkContextTimeout", "redissegment.nodeOptions"),
		entry(provider, "checkContextTimeout", "redissegment.clusterOptions"),
		entry(provider, newFunc, "redissegment.txClient"),
		entry(provider, newFunc, "redissegment.clusterOptions"),
		entry("modules/core/segment/redissegment/snapshot.go", "Provider.primaryOf", "redissegment.masterFinder"),
	}
}

// retrieverAssertions are the lookups on the retriever, made once by retriever.Adapt: the generations of Init, and
// two optional capabilities of the one-method port.
func retrieverAssertions() []archtest.Allowed {
	generations := []string{
		"retriever.InitializableRetrieverLegacy", "retriever.InitializableRetriever",
		"retriever.InitializableRetrieverWithFlagset",
	}
	optional := []string{"retriever.CommonInitializableRetriever", "retriever.FormatHinter"}
	allowed := make([]archtest.Allowed, 0, len(generations)+len(optional))

	for _, typ := range generations {
		allowed = append(allowed, archtest.Allowed{
			File: "retriever/managed.go", Func: "Adapt", Type: typ,
			Group: archtest.GroupKept, Reason: retrieverGenerations,
		})
	}

	for _, typ := range optional {
		allowed = append(allowed, archtest.Allowed{
			File: "retriever/managed.go", Func: "Adapt", Type: typ,
			Group: archtest.GroupKept, Reason: retrieverOptional,
		})
	}

	return allowed
}

// goRedisClients is why the lookups on the go-redis client are not capabilities of a port of this module.
const goRedisClients = "the go-redis client types differ in the methods they have (Options, TxPipelined, " +
	"MasterForKey exist on a node, a cluster or a universal client only): a third-party contract, and the port " +
	"Client is the one method that all of them share"

// retrieverGenerations is why the type switch on the retriever is not a capability lookup.
const retrieverGenerations = "the retriever contract has three generations of Init behind the one-method port, which " +
	"user code implements: a dispatch on the version, made once by retriever.Adapt, not an optional capability"

// retrieverOptional is why the lookups of Shutdown, Status and the format hint on the retriever are kept.
const retrieverOptional = "an optional capability (Shutdown and Status, or the format hint) of the retriever port, " +
	"which is one method that user code implements: it cannot gain a method or a capabilities struct without " +
	"breaking that code, so retriever.Adapt looks it up once"

// exporterGenerations is why the type switch on the exporter is not a capability lookup.
const (
	exporterFile  = "exporter/data_exporter.go"
	exporterFunc  = "dataExporterImpl.sendEvents"
	typeUnwrapAll = "interface{Unwrap() []error}"
)

const exporterGenerations = "the exporter contract has three generations behind the union type CommonExporter: a " +
	"dispatch on the version, not an optional capability"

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

// TestCheckAssertions_Repository fails when non-test code of the repository asserts a value to an inline interface, or
// asserts a value of one of its own ports to another interface, and the assertion is not in the allow-list.
func TestCheckAssertions_Repository(t *testing.T) {
	t.Parallel()

	findings, err := archtest.CheckAssertions(
		context.Background(),
		"../..",
		repositoryBuilds(),
		keptAssertions(),
	)
	require.NoError(t, err)

	for _, finding := range findings {
		assert.Fail(t, finding.String())
	}
}

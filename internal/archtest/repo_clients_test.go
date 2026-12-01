package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The kinds of outgoing client that every client of the relay is built through a seam for: the seam gives the client
// its OpenTelemetry providers (see "Instrumented clients" in docs/dev/architecture.md).
const (
	clientHTTP      = "net/http client or transport"
	clientAWS       = "AWS SDK client or configuration"
	clientRedis     = "go-redis client"
	clientValkey    = "valkey-go client"
	clientGCS       = "Google Cloud client"
	clientAzure     = "Azure client"
	clientMongo     = "MongoDB client"
	clientPostgres  = "PostgreSQL pool"
	clientKubernete = "Kubernetes client"
	clientKafka     = "Kafka client"
	clientPubSub    = "Pub/Sub client"
)

// clientAllowed is a construction of a client that the check lets through: File builds Count clients of the kind, for
// the Reason. The check fails for more (a client built outside its seam) and for fewer (the list only shrinks).
type clientAllowed struct {
	File   string
	Kind   string
	Reason string
	Count  int
}

const (
	funcNewClient = "NewClient"
	pkgAzblob     = "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"

	reasonSeamHTTP   = "the seam of the net/http clients (pkgs/httpclient)"
	reasonAWSFactory = "the AWS factory builds every AWS configuration of the relay, and gives its clients the tracer " +
		"provider of the SDK's own tracing"
	reasonAWSDerived = "the SQS client of the factory, built from the configuration of the connection"
	reasonSegments   = "the Redis and Valkey clients of the segment stores are built here, with the tracing hook"
	reasonHTTPStore  = "the http store builds its own transport (dial checks, redirect policy) and wraps it with its " +
		"Tracing providers"
	reasonNextPR = "not instrumented yet: next pull request of #274"
)

// clientAllowList is every construction of an outgoing client in non-test code of the repository.
func clientAllowList() []clientAllowed {
	pending := func(file, kind string, count int) clientAllowed {
		return clientAllowed{File: file, Kind: kind, Count: count, Reason: reasonNextPR}
	}

	return []clientAllowed{
		{File: "pkgs/httpclient/httpclient.go", Kind: clientHTTP, Count: 1, Reason: reasonSeamHTTP},
		{File: "pkgs/tracing/transport.go", Kind: clientHTTP, Count: 1, Reason: "the client of the seam with the " +
			"instrumented transport (tracing.Providers.HTTPClient)"},
		{File: "internal/connection/factory.go", Kind: clientHTTP, Count: 3, Reason: "the HTTP client of an AWS " +
			"connection: the SDK traces the operation, its attempts and the HTTP call itself, so the transport is not wrapped"},
		{File: "internal/connection/factory.go", Kind: clientAWS, Count: 4, Reason: reasonAWSFactory},
		{File: "internal/connection/tracing.go", Kind: clientAWS, Count: 1, Reason: reasonAWSDerived},
		{File: "cmd/relayproxy/segmentstore/dial_redis.go", Kind: clientRedis, Count: 1, Reason: reasonSegments},
		{File: "cmd/relayproxy/segmentstore/dial_valkey.go", Kind: clientValkey, Count: 2, Reason: reasonSegments},
		{
			File: "cmd/relayproxy/flagsource/objectstore/httpstore/httpstore.go", Kind: clientHTTP, Count: 2,
			Reason: reasonHTTPStore,
		},

		pending("cmd/relayproxy/flagsource/objectstore/storekit/cloudtransport.go", clientHTTP, 2),
		pending("exporter/webhookexporter/exporter.go", clientHTTP, 1),
		pending("notifier/discordnotifier/notifier.go", clientHTTP, 1),
		pending("notifier/slacknotifier/notifier.go", clientHTTP, 1),
		pending("notifier/webhooknotifier/notifier.go", clientHTTP, 1),
		pending("retriever/gitlabretriever/retriever.go", clientHTTP, 1),
		pending("retriever/httpretriever/retriever.go", clientHTTP, 1),
		pending("retriever/shared/http.go", clientHTTP, 1),
		pending("cmd/relayproxy/flagsource/objectstore/gcsstore/gcsstore.go", clientGCS, 1),
		pending("cmd/cli/evaluate/retrieverconf/init/retriever_init.go", clientAWS, 1),
		pending("cmd/cli/segment/deps.go", clientRedis, 1),
		pending("cmd/cli/segment/deps.go", clientValkey, 1),
		pending("exporter/azureexporter/exporter.go", clientAzure, 2),
		pending("exporter/gcstorageexporter/exporter.go", clientGCS, 1),
		pending("exporter/kinesisexporter/exporter.go", clientAWS, 2),
		pending("exporter/pubsubexporter/exporter.go", clientPubSub, 1),
		pending("exporter/pubsubexporterv2/exporter.go", clientPubSub, 1),
		pending("exporter/redshiftexporter/exporter.go", clientAWS, 2),
		pending("exporter/s3exporterv2/exporter.go", clientAWS, 2),
		pending("exporter/sqsexporter/exporter.go", clientAWS, 2),
		pending("modules/core/segment/redissegment/provider.go", clientRedis, 1),
		pending("modules/core/segment/valkeysegment/provider.go", clientValkey, 1),
		pending("retriever/azblobstorageretriever/retriever.go", clientAzure, 2),
		pending("retriever/gcstorageretriever/retriever.go", clientGCS, 1),
		pending("retriever/k8sretriever/retriever.go", clientKubernete, 1),
		pending("retriever/mongodbretriever/retriever.go", clientMongo, 1),
		pending("retriever/postgresqlretriever/postgres.go", clientPostgres, 1),
		pending("retriever/redisretriever/retriever.go", clientRedis, 1),
		pending("retriever/s3retrieverv2/retriever.go", clientAWS, 2),
	}
}

// clientRules says which construction is a client of which kind, by the import path of the package and the name that
// builds it. A composite literal of a type is a Type, a call is a Func.
type clientRule struct {
	pkg   string
	name  string
	kind  string
	isLit bool
}

func clientRules() []clientRule {
	const (
		awsConfig = "github.com/aws/aws-sdk-go-v2/config"
		redisPkg  = "github.com/redis/go-redis/v9"
		httpSeam  = "github.com/blackbirdworks/semaphore/pkgs/httpclient"
	)

	rules := []clientRule{
		{pkg: "net/http", name: "Client", kind: clientHTTP, isLit: true},
		{pkg: "net/http", name: "Transport", kind: clientHTTP, isLit: true},
		{pkg: awsConfig, name: "LoadDefaultConfig", kind: clientAWS},
		// the clients of the seam that are built without the providers: they carry no instrumentation
		{pkg: httpSeam, name: "DefaultHTTPClient", kind: clientHTTP},
		{pkg: httpSeam, name: "WithTimeout", kind: clientHTTP},
		{pkg: httpSeam, name: "NewHTTPClient", kind: clientHTTP},
		{pkg: "github.com/valkey-io/valkey-go", name: funcNewClient, kind: clientValkey},
		{pkg: "github.com/valkey-io/valkey-go/valkeyotel", name: funcNewClient, kind: clientValkey},
		{pkg: "cloud.google.com/go/storage", name: funcNewClient, kind: clientGCS},
		{pkg: "cloud.google.com/go/pubsub", name: funcNewClient, kind: clientPubSub},
		{pkg: "cloud.google.com/go/pubsub/v2", name: funcNewClient, kind: clientPubSub},
		{pkg: "go.mongodb.org/mongo-driver/mongo", name: "Connect", kind: clientMongo},
		{pkg: "go.mongodb.org/mongo-driver/v2/mongo", name: "Connect", kind: clientMongo},
		{pkg: "github.com/jackc/pgx/v5/pgxpool", name: "New", kind: clientPostgres},
		{pkg: "k8s.io/client-go/kubernetes", name: "NewForConfig", kind: clientKubernete},
		{pkg: pkgAzblob, name: funcNewClient, kind: clientAzure},
		{pkg: pkgAzblob, name: "NewClientWithSharedKeyCredential", kind: clientAzure},
	}

	redisNames := []string{funcNewClient, "NewUniversalClient", "NewClusterClient", "NewFailoverClient"}
	redisRules := make([]clientRule, 0, len(redisNames))

	for _, name := range redisNames {
		redisRules = append(redisRules, clientRule{pkg: redisPkg, name: name, kind: clientRedis})
	}

	return slices.Concat(rules, redisRules)
}

// clientPackageNames are the packages whose name is not the last element of their import path.
func clientPackageNames() map[string]string {
	return map[string]string{
		"github.com/valkey-io/valkey-go":       "valkey",
		"github.com/redis/go-redis/v9":         "redis",
		"go.mongodb.org/mongo-driver/mongo":    "mongo",
		"go.mongodb.org/mongo-driver/v2/mongo": "mongo",
		"k8s.io/client-go/kubernetes":          "kubernetes",
		pkgAzblob:                              "azblob",
	}
}

// clientSkipped are the directories whose code is not code of the relay: doubles, tools and the tests' own servers.
func clientSkipped() []string {
	return []string{
		"testhelpers", "modules/core/testhelpers", "internal/loadtest", "internal/fleet", "internal/testproxy",
		"internal/archtest", "internal/docstest", "openfeature", "cmd/relayproxy/testdata", "docs", "node_modules",
		"cmd/relayproxy/flagsource/objectstore/storetest", "modules/core/segment/segmenttest",
		"modules/core/segment/segmentadmin/admintest",
	}
}

// importNames maps the name of each import of the file to its path.
func importNames(t *testing.T, file *ast.File) map[string]string {
	t.Helper()

	names := map[string]string{}

	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		require.NoError(t, err)

		name := filepath.Base(importPath)
		if strings.HasPrefix(name, "v") && len(name) <= 3 { // a major version: the name is the element before
			name = filepath.Base(filepath.Dir(importPath))
		}

		if named, ok := clientPackageNames()[importPath]; ok {
			name = named
		}

		if spec.Name != nil {
			name = spec.Name.Name
		}

		names[name] = importPath
	}

	return names
}

// kindOf is the kind of client that the expression builds, "" when it builds none. A literal is a type, a call a
// function.
func kindOf(expr ast.Expr, isLit bool, names map[string]string) string {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return ""
	}

	pkg, ok := sel.X.(*ast.Ident)
	if !ok {
		return ""
	}

	for _, rule := range clientRules() {
		if rule.isLit == isLit && rule.name == sel.Sel.Name && names[pkg.Name] == rule.pkg {
			return rule.kind
		}
	}

	// the New function of the generated client of an AWS service (s3.NewFromConfig, sqs.NewFromConfig, ...)
	if !isLit && sel.Sel.Name == "NewFromConfig" &&
		strings.HasPrefix(names[pkg.Name], "github.com/aws/aws-sdk-go-v2/") {
		return clientAWS
	}

	return ""
}

// clientsOf counts the constructions of clients of the file, by kind.
func clientsOf(t *testing.T, path string) map[string]int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	require.NoError(t, err)

	names := importNames(t, file)
	counts := map[string]int{}

	ast.Inspect(file, func(node ast.Node) bool {
		var kind string

		switch n := node.(type) {
		case *ast.CompositeLit:
			kind = kindOf(n.Type, true, names)
		case *ast.CallExpr:
			kind = kindOf(n.Fun, false, names)
		}

		if kind != "" {
			counts[kind]++
		}

		return true
	})

	return counts
}

// scanClients counts the clients of every non-test file of the repository, by file and kind.
func scanClients(t *testing.T, root string) map[[2]string]int {
	t.Helper()

	skipped := clientSkipped()
	found := map[[2]string]int{}

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}

		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			hidden := strings.HasPrefix(entry.Name(), ".") && rel != "."
			if hidden || slices.Contains(skipped, rel) || entry.Name() == "vendor" {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			for kind, count := range clientsOf(t, path) {
				found[[2]string{rel, kind}] = count
			}
		}

		return nil
	})
	require.NoError(t, err)

	return found
}

// clientProblems compares what the scan found with the allow-list.
func clientProblems(found map[[2]string]int, list []clientAllowed) []string {
	allowed := map[[2]string]clientAllowed{}

	for _, entry := range list {
		if entry.Count > 0 {
			allowed[[2]string{entry.File, entry.Kind}] = entry
		}
	}

	var problems []string

	for key, count := range found {
		entry, ok := allowed[key]

		switch {
		case !ok:
			problems = append(problems, key[0]+" builds "+strconv.Itoa(count)+" "+key[1]+
				" outside its seam: build it through the seam, or list it with a reason")
		case entry.Count != count:
			problems = append(problems, key[0]+" builds "+strconv.Itoa(count)+" "+key[1]+", the list says "+
				strconv.Itoa(entry.Count)+": fix the list")
		}
	}

	for key, entry := range allowed {
		if _, ok := found[key]; !ok {
			problems = append(problems, entry.File+" no longer builds a "+entry.Kind+": remove the entry")
		}
	}

	slices.Sort(problems)

	return problems
}

// TestClients_Repository fails when non-test code builds an outgoing client outside its seam: a net/http client or
// transport, an AWS client or configuration, a go-redis or valkey-go client, or one of the other SDK clients of the
// relay. The clients that are not behind a seam yet are in the allow-list with the pull request that gives them one.
func TestClients_Repository(t *testing.T) {
	t.Parallel()

	list := clientAllowList()

	for _, entry := range list {
		assert.NotEmpty(t, entry.Reason, "%s: an entry has a reason", entry.File)
	}

	for _, problem := range clientProblems(scanClients(t, "../.."), list) {
		assert.Fail(t, problem)
	}
}

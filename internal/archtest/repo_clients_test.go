package archtest_test

import (
	"fmt"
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
// its OpenTelemetry providers (rule 6, "Instrumented clients", in "The rules" of docs/dev/architecture.md).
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
	clientBigQuery  = "BigQuery client"
	clientTeams     = "Microsoft Teams client"
	clientDefaultHT = "net/http default client, default transport or helper"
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
	funcNew       = "New"
	pkgNetHTTP    = "net/http"
	pkgSarama     = "github.com/IBM/sarama"
	pkgTeams      = "github.com/atc0005/go-teams-notify/v2"
	pkgAzblob     = "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"

	reasonSeamHTTP   = "the seam of the net/http clients (pkgs/httpclient)"
	reasonAWSFactory = "the AWS factory builds every AWS configuration of the relay, and gives its clients the tracer " +
		"provider of the SDK's own tracing"
	reasonAWSDerived = "the SQS client of the factory, built from the configuration of the connection"
	reasonSegments   = "the client of a segment store kind is built by its dial package, with the tracing hook"
	reasonHTTPStore  = "the http store builds its own transport (dial checks, redirect policy) and wraps it with its " +
		"Tracing providers"
	reasonCloudStore = "the store of the cloud stores wraps this transport with its Tracing providers"
	reasonWebhookURL = "the default client when the caller gives none; the relay gives the client of its Tracing " +
		"providers with tracing.WithSecretPath (spans record scheme and host only: the path of the URL is the secret)"
	reasonNoOTel    = "the CLI does not run OpenTelemetry: it has no providers to give the client"
	reasonRetriever = "a retriever is built by the embedding program only (the relay reads flags through its object " +
		"stores, the CLI runs no OpenTelemetry): it has no providers; the program passes a client it instrumented"
	reasonAWSFallback = "the client the exporter or retriever builds when its caller gives no configuration or client; " +
		"the relay gives the configuration of its factory and the tracer provider option"
	reasonGoogle = "the Google API transport instruments the client by itself (otelhttp, otelgrpc) with the global " +
		"OpenTelemetry providers that the relay installs"
	reasonDial = "Dial builds a client for the embedded engine and the CLI; the relay builds its clients in " +
		"internal/relay/segmentstore/redisdial and valkeydial, with the tracing hook, and hands them to New"
	reasonAzureExporter = "the client takes the options of the exporter, which the relay sets with an instrumented " +
		"transport"
)

// clientAllowList is every construction of an outgoing client in non-test code of the repository.
func clientAllowList() []clientAllowed {
	reasoned := func(file, kind string, count int, reason string) clientAllowed {
		return clientAllowed{File: file, Kind: kind, Count: count, Reason: reason}
	}

	return []clientAllowed{
		{File: "pkgs/httpclient/httpclient.go", Kind: clientHTTP, Count: 1, Reason: reasonSeamHTTP},
		{File: "pkgs/tracing/transport.go", Kind: clientHTTP, Count: 1, Reason: "the client of the seam with the " +
			"instrumented transport (tracing.Providers.HTTPClient)"},
		{File: "internal/connection/factory.go", Kind: clientHTTP, Count: 3, Reason: "the HTTP client of an AWS " +
			"connection: the SDK traces the operation, its attempts and the HTTP call itself, so the transport is not wrapped"},
		{File: "internal/connection/factory.go", Kind: clientAWS, Count: 4, Reason: reasonAWSFactory},
		{File: "internal/connection/tracing.go", Kind: clientAWS, Count: 2, Reason: reasonAWSDerived},
		{File: "internal/connection/dax.go", Kind: clientAWS, Count: 1, Reason: "the DAX client takes no middleware: " +
			"the factory wraps it in a type that records one client span for each call"},
		{
			File:   "internal/relay/segmentstore/redisdial/redisdial.go",
			Kind:   clientRedis,
			Count:  1,
			Reason: reasonSegments,
		},
		reasoned("internal/relay/segmentstore/mongodial/mongodial.go", clientMongo, 1,
			"left untraced for now, by decision of the owner: the stock instrumentation of driver v2 is not released "+
				"(opentelemetry-go-contrib#10497); the dialer is the one place that builds the client of the segments"),
		{
			File:   "internal/relay/segmentstore/valkeydial/valkeydial.go",
			Kind:   clientValkey,
			Count:  2,
			Reason: reasonSegments,
		},
		{
			File: "internal/relay/flagsource/objectstore/httpstore/httpstore.go", Kind: clientHTTP, Count: 2,
			Reason: reasonHTTPStore,
		},

		reasoned("internal/relay/flagsource/objectstore/storekit/cloudtransport.go", clientHTTP, 2, reasonCloudStore),
		reasoned(
			"internal/relay/events/tracing.go",
			clientHTTP,
			1,
			"the client of the Azure exporter with the instrumented "+
				"transport of the seam (no client timeout, as the blob client had none before)",
		),
		reasoned("exporter/webhookexporter/exporter.go", clientHTTP, 1, reasonWebhookURL),
		reasoned("notifier/discordnotifier/notifier.go", clientHTTP, 1, reasonWebhookURL),
		reasoned("notifier/slacknotifier/notifier.go", clientHTTP, 1, reasonWebhookURL),
		reasoned("notifier/webhooknotifier/notifier.go", clientHTTP, 1, reasonWebhookURL),
		reasoned("retriever/gitlabretriever/retriever.go", clientHTTP, 1, reasonRetriever),
		reasoned("retriever/httpretriever/retriever.go", clientHTTP, 1, "left untraced by decision of the owner: "+
			"stock otelhttp records the URL, its query included, in url.full, and the URL of this retriever can carry a token; "+
			reasonRetriever),
		reasoned("retriever/shared/http.go", clientHTTP, 1, reasonRetriever),
		reasoned("internal/relay/flagsource/objectstore/gcsstore/gcsstore.go", clientGCS, 1,
			"the HTTP client of the store, which wraps its transport with its Tracing providers"),
		reasoned("cmd/cli/evaluate/retrieverconf/init/retriever_init.go", clientAWS, 1, reasonNoOTel),
		reasoned("cmd/cli/segment/deps.go", clientRedis, 1, reasonNoOTel),
		reasoned("cmd/cli/segment/deps.go", clientValkey, 1, reasonNoOTel),
		reasoned("exporter/azureexporter/exporter.go", clientAzure, 2, reasonAzureExporter),
		reasoned("exporter/gcstorageexporter/exporter.go", clientGCS, 1, reasonGoogle),
		reasoned("exporter/kinesisexporter/exporter.go", clientAWS, 2, reasonAWSFallback),
		reasoned("exporter/pubsubexporterv2/exporter.go", clientPubSub, 1, reasonGoogle),
		reasoned("exporter/redshiftexporter/exporter.go", clientAWS, 2, reasonAWSFallback),
		reasoned("exporter/s3exporterv2/exporter.go", clientAWS, 2, reasonAWSFallback),
		reasoned("exporter/sqsexporter/exporter.go", clientAWS, 2, reasonAWSFallback),
		reasoned("modules/core/segment/redissegment/provider.go", clientRedis, 1, reasonDial),
		reasoned("modules/core/segment/valkeysegment/provider.go", clientValkey, 1, reasonDial),
		reasoned("retriever/azblobstorageretriever/retriever.go", clientAzure, 2, reasonRetriever),
		reasoned("retriever/gcstorageretriever/retriever.go", clientGCS, 1, reasonRetriever),
		reasoned("internal/relay/flagsource/objectstore/configmapstore/configmapstore.go", clientKubernete, 2,
			"the store gives the HTTP client the transport it wrapped with its Tracing providers (client-go setting "+
				"WrapTransport); the REST client is built over that HTTP client"),
		reasoned("retriever/k8sretriever/retriever.go", clientKubernete, 1, reasonRetriever),
		reasoned("internal/relay/flagsource/objectstore/mongostore/mongostore.go", clientMongo, 1,
			"left untraced for now, by decision of the owner: the stock instrumentation of driver v2 is not released "+
				"(opentelemetry-go-contrib#10497); the store keeps the seam where its monitor is attached"),
		reasoned(
			"internal/relay/flagsource/objectstore/postgresstore/postgresstore.go",
			clientPostgres,
			1,
			"the store gives the pool the tracer of the stock otelpgx instrumentation (wrapped to drop the message of a "+
				"failure), built from its Tracing providers",
		),
		reasoned("retriever/mongodbretriever/retriever.go", clientMongo, 1, reasonRetriever),
		reasoned(
			"retriever/postgresqlretriever/postgres.go",
			clientPostgres,
			1,
			"not built by the relay: a third-party tracer (otelpgx) exists, but the relay has no PostgreSQL retriever "+
				"to instrument; "+reasonRetriever,
		),
		reasoned("retriever/redisretriever/retriever.go", clientRedis, 1, reasonRetriever),
		reasoned("retriever/s3retrieverv2/retriever.go", clientAWS, 2, reasonRetriever),
		reasoned("exporter/kafkaexporter/exporter.go", clientKafka, 1, "the exporter builds the one producer of its "+
			"settings (sarama has no stock OpenTelemetry hook) and records the producer span and the trace headers of "+
			"each send itself, from its Tracing providers"),
		reasoned("exporter/bigqueryexporter/exporter.go", clientBigQuery, 1, reasonGoogle),
		reasoned(
			"notifier/microsoftteamsnotifier/notifier.go",
			clientTeams,
			1,
			"the Teams client is built on first use "+
				"and takes the HTTP client of the notifier (SetHTTPClient), which the relay gives with its Tracing providers",
		),
		reasoned("pkgs/httpsettings/httpsettings.go", clientHTTP, 1, "a scratch transport that Check applies the "+
			"settings to, to validate them; it is never used to send a request"),
		reasoned("pkgs/tracing/transport.go", clientDefaultHT, 1, "the base of the instrumented transport when the "+
			"caller gives none: the seam wraps it, it is never used bare"),
		reasoned(
			"retriever/httpretriever/retriever.go",
			clientDefaultHT,
			1,
			"the transport the retriever clones to add "+
				"its TLS settings when the caller gives none (a clone, never the shared value itself); "+reasonRetriever,
		),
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
		{pkg: pkgNetHTTP, name: "Client", kind: clientHTTP, isLit: true},
		{pkg: pkgNetHTTP, name: "Transport", kind: clientHTTP, isLit: true},
		{pkg: pkgSarama, name: "NewSyncProducer", kind: clientKafka},
		{pkg: pkgSarama, name: "NewAsyncProducer", kind: clientKafka},
		{pkg: pkgSarama, name: "NewClient", kind: clientKafka},
		{pkg: pkgSarama, name: "NewConsumer", kind: clientKafka},
		{pkg: pkgSarama, name: "NewConsumerGroup", kind: clientKafka},
		{pkg: pkgSarama, name: "NewClusterAdmin", kind: clientKafka},
		{pkg: pkgSarama, name: "NewBroker", kind: clientKafka},
		{pkg: "cloud.google.com/go/bigquery", name: funcNewClient, kind: clientBigQuery},
		{pkg: pkgTeams, name: "NewTeamsClient", kind: clientTeams},
		{pkg: pkgTeams, name: funcNewClient, kind: clientTeams},
		{pkg: awsConfig, name: "LoadDefaultConfig", kind: clientAWS},
		{pkg: "github.com/aws/aws-dax-go-v2/dax", name: funcNew, kind: clientAWS},
		// the clients of the seam that are built without the providers: they carry no instrumentation
		{pkg: httpSeam, name: "DefaultHTTPClient", kind: clientHTTP},
		{pkg: httpSeam, name: "WithTimeout", kind: clientHTTP},
		{pkg: httpSeam, name: "NewHTTPClient", kind: clientHTTP},
		{pkg: pkgValkeyGo, name: funcNewClient, kind: clientValkey},
		{pkg: "github.com/valkey-io/valkey-go/valkeyotel", name: funcNewClient, kind: clientValkey},
		{pkg: "cloud.google.com/go/storage", name: funcNewClient, kind: clientGCS},
		{pkg: "cloud.google.com/go/pubsub/v2", name: funcNewClient, kind: clientPubSub},
		{pkg: "go.mongodb.org/mongo-driver/v2/mongo", name: "Connect", kind: clientMongo},
		{pkg: "github.com/jackc/pgx/v5/pgxpool", name: "New", kind: clientPostgres},
		{pkg: "github.com/jackc/pgx/v5/pgxpool", name: "NewWithConfig", kind: clientPostgres},
		{pkg: "k8s.io/client-go/kubernetes", name: "NewForConfig", kind: clientKubernete},
		{pkg: "k8s.io/client-go/rest", name: "RESTClientForConfigAndClient", kind: clientKubernete},
		{pkg: "k8s.io/client-go/rest", name: "HTTPClientFor", kind: clientKubernete},
		{pkg: pkgAzblob, name: funcNewClient, kind: clientAzure},
		{pkg: pkgAzblob, name: "NewClientWithSharedKeyCredential", kind: clientAzure},
	}

	// the defaults of net/http are shared by the whole process and carry no instrumentation: the guard counts every
	// reference (a call, a method value, a value stored or passed)
	httpNames := []string{"DefaultClient", "DefaultTransport", "Get", "Head", "Post", "PostForm"}
	httpRules := make([]clientRule, 0, len(httpNames))

	for _, name := range httpNames {
		httpRules = append(httpRules, clientRule{pkg: pkgNetHTTP, name: name, kind: clientDefaultHT})
	}

	redisNames := []string{funcNewClient, "NewUniversalClient", "NewClusterClient", "NewFailoverClient"}
	redisRules := make([]clientRule, 0, len(redisNames))

	for _, name := range redisNames {
		redisRules = append(redisRules, clientRule{pkg: redisPkg, name: name, kind: clientRedis})
	}

	return slices.Concat(rules, httpRules, redisRules)
}

// clientPackageNames are the packages whose name is not the last element of their import path.
func clientPackageNames() map[string]string {
	return map[string]string{
		pkgValkeyGo:                            "valkey",
		"github.com/redis/go-redis/v9":         "redis",
		"go.mongodb.org/mongo-driver/v2/mongo": "mongo",
		"k8s.io/client-go/kubernetes":          "kubernetes",
		pkgAzblob:                              "azblob",
		pkgTeams:                               "goteamsnotify",
	}
}

// clientSkipped are the directories whose code is not code of the relay: doubles, tools and the tests' own servers.
func clientSkipped() []string {
	return []string{
		"testhelpers", "modules/core/testhelpers", "internal/loadtest", "internal/fleet", "internal/testproxy",
		"internal/archtest", "internal/docstest", "openfeature", "internal/relay/testdata", "docs", "node_modules",
		"internal/relay/flagsource/objectstore/storetest", "modules/core/segment/segmenttest",
		"modules/core/segment/segmentadmin/admintest",
	}
}

// defaultImportName is the name that a package of the import path has in a file that imports it without a name.
func defaultImportName(importPath string) string {
	if named, ok := clientPackageNames()[importPath]; ok {
		return named
	}

	name := filepath.Base(importPath)
	if strings.HasPrefix(name, "v") && len(name) <= 3 { // a major version: the name is the element before
		name = filepath.Base(filepath.Dir(importPath))
	}

	return name
}

// importNames maps the name of each import of the file to its path.
func importNames(t *testing.T, file *ast.File) map[string]string {
	t.Helper()

	names := map[string]string{}

	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		require.NoError(t, err)

		name := defaultImportName(importPath)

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
func clientsOf(t *testing.T, path string) (map[string]int, []string) {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution|parser.ParseComments)
	require.NoError(t, err)

	// a generated file is no code that anyone writes: the guards of the repository skip it
	if ast.IsGenerated(file) {
		return nil, nil
	}

	return clientsInFile(t, file), aliasedClientImports(file)
}

// clientsInFile counts the constructions of clients of a parsed file, by kind.
func clientsInFile(t *testing.T, file *ast.File) map[string]int {
	t.Helper()

	names := importNames(t, file)
	counts := map[string]int{}

	ast.Inspect(file, func(node ast.Node) bool {
		var kind string

		switch typed := node.(type) {
		case *ast.CompositeLit:
			kind = kindOf(typed.Type, true, names)
		case *ast.SelectorExpr: // a call, a method value (f := sarama.NewClient) or a stored function: all count
			kind = kindOf(typed, false, names)
		case *ast.CallExpr: // new(http.Client): a zero value, as a literal is
			if fun, ok := typed.Fun.(*ast.Ident); ok && fun.Name == "new" && len(typed.Args) == 1 {
				kind = kindOf(typed.Args[0], true, names)
			}
		case *ast.ValueSpec: // var c http.Client: a zero value (a pointer, *http.Client, is a reference)
			if typed.Type != nil {
				kind = kindOf(typed.Type, true, names)
			}
		}

		if kind != "" {
			counts[kind]++
		}

		return true
	})

	return counts
}

// clientWatched are the packages whose import the guard follows by their own name: an alias or a dot import of one of
// them would hide a construction, so the guard refuses it.
func clientWatched() map[string]bool {
	watched := map[string]bool{}

	for _, rule := range clientRules() {
		watched[rule.pkg] = true
	}

	return watched
}

// aliasedClientImports lists the imports of a watched package under another name than its own, or with a dot. A name
// that is the package's own (the tools write it when the last element of the path differs, as for a major version) is
// no alias.
func aliasedClientImports(file *ast.File) []string {
	var refused []string

	watched := clientWatched()

	for _, spec := range file.Imports {
		importPath, _ := strconv.Unquote(spec.Path.Value)
		if watched[importPath] && spec.Name != nil && spec.Name.Name != "_" &&
			spec.Name.Name != defaultImportName(importPath) {
			refused = append(refused, importPath+" as "+spec.Name.Name)
		}
	}

	return refused
}

// scanClients counts the clients of every non-test file of the repository, by file and kind.
func scanClients(t *testing.T, root string) (map[[2]string]int, []string) {
	t.Helper()

	var refused []string

	skipped := clientSkipped()
	found := map[[2]string]int{}

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return fmt.Errorf("rel: %w", relErr)
		}

		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			hidden := strings.HasPrefix(entry.Name(), ".") && rel != "."
			if hidden || slices.Contains(skipped, rel) || entry.Name() == dirVendor {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			counts, bad := clientsOf(t, path)
			for kind, count := range counts {
				found[[2]string{rel, kind}] = count
			}

			for _, entryBad := range bad {
				refused = append(refused, rel+": "+entryBad)
			}
		}

		return nil
	})
	require.NoError(t, err)

	return found, refused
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

	found, refused := scanClients(t, "../..")

	assert.Empty(t, refused, "import the client packages under their own names: the guard does not follow an alias")

	for _, problem := range clientProblems(found, list) {
		assert.Fail(t, problem)
	}
}

// The checker counts every construction and reference of the new kinds, and refuses an aliased or dot import.
func TestClients_Checker(t *testing.T) {
	t.Parallel()

	const (
		sarama  = "import \"github.com/IBM/sarama\"\n"
		nethttp = "import \"net/http\"\n"
		teams   = "github.com/atc0005/go-teams-notify/v2"
	)

	tests := []struct {
		name        string
		src         string
		wantKind    string
		want        int
		wantRefused int
	}{
		{
			name: "sarama producer", wantKind: clientKafka, want: 1,
			src: sarama + "func f() { _, _ = sarama.NewSyncProducer(nil, nil) }",
		},
		{
			name: "sarama async producer and client", wantKind: clientKafka, want: 2,
			src: sarama + "func f() { sarama.NewAsyncProducer(nil, nil); sarama.NewClient(nil, nil) }",
		},
		{
			name: "sarama method value", wantKind: clientKafka, want: 1,
			src: sarama + "func f() { g := sarama.NewClient; _ = g }",
		},
		{
			name: "sarama package variable", wantKind: clientKafka, want: 1,
			src: sarama + "var newClient = sarama.NewClient",
		},
		{
			name: "sarama config is no client", wantKind: clientKafka,
			src: sarama + "func f() { _ = sarama.NewConfig() }",
		},
		{
			name: "bigquery", wantKind: clientBigQuery, want: 1,
			src: "import \"cloud.google.com/go/bigquery\"\nfunc f() { _, _ = bigquery.NewClient(nil, \"p\") }",
		},
		{
			name: "teams under another name", wantKind: clientTeams, want: 1, wantRefused: 1,
			src: "import goteams \"" + teams + "\"\nfunc f() { _ = goteams.NewTeamsClient() }",
		},
		{
			name: "teams under its own name", wantKind: clientTeams, want: 1,
			src: "import goteamsnotify \"" + teams + "\"\nfunc f() { _ = goteamsnotify.NewTeamsClient() }",
		},
		{
			name: "default client", wantKind: clientDefaultHT, want: 1,
			src: nethttp + "func f() { _, _ = http.DefaultClient.Do(nil) }",
		},
		{
			name: "default transport stored", wantKind: clientDefaultHT, want: 1,
			src: nethttp + "var rt = http.DefaultTransport",
		},
		{
			name:     "helpers",
			wantKind: clientDefaultHT,
			want:     4,
			src: nethttp + "func f() { http.Get(\"\"); http.Head(\"\"); http.Post(\"\", \"\", nil); " +
				"http.PostForm(\"\", nil) }",
		},
		{
			name: "helper as a method value", wantKind: clientDefaultHT, want: 1,
			src: nethttp + "func f() { g := http.Get; _ = g }",
		},
		{
			name: "new client and new transport", wantKind: clientHTTP, want: 2,
			src: nethttp + "func f() { _ = new(http.Client); _ = new(http.Transport) }",
		},
		{
			name:     "zero value variables",
			wantKind: clientHTTP,
			want:     3,
			src:      nethttp + "var c http.Client\nfunc f() { var t http.Transport; var d, e http.Client; _, _, _ = t, d, e }",
		},
		{
			name: "a pointer variable is a reference", wantKind: clientHTTP,
			src: nethttp + "var c *http.Client",
		},
		{
			name: "sarama consumers, admin and broker", wantKind: clientKafka, want: 4,
			src: sarama + "func f() { sarama.NewConsumer(nil, nil); sarama.NewConsumerGroup(nil, \"\", nil); " +
				"sarama.NewClusterAdmin(nil, nil); sarama.NewBroker(\"\") }",
		},
		{
			name: "teams older constructor", wantKind: clientTeams, want: 1,
			src: "import goteamsnotify \"" + teams + "\"\nfunc f() { _ = goteamsnotify.NewClient() }",
		},
		{
			name: "zero client literal", wantKind: clientHTTP, want: 1,
			src: nethttp + "func f() { _ = &http.Client{} }",
		},
		{
			name: "other http names", wantKind: clientDefaultHT,
			src: nethttp + "func f() { _ = http.StatusOK; _ = http.NewRequest }",
		},
		{
			name: "dot import", wantKind: clientDefaultHT, wantRefused: 1,
			src: "import . \"net/http\"\nfunc f() { _, _ = Get(\"\") }",
		},
		{
			name: "aliased http", wantKind: clientDefaultHT, want: 1, wantRefused: 1,
			src: "import h \"net/http\"\nfunc f() { _, _ = h.Get(\"\") }",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			src := "package p\n\n" + tcase.src

			file, err := parser.ParseFile(token.NewFileSet(), "p.go", src, parser.SkipObjectResolution)
			require.NoError(t, err)

			assert.Equal(t, tcase.want, clientsInFile(t, file)[tcase.wantKind])
			assert.Len(t, aliasedClientImports(file), tcase.wantRefused)
		})
	}
}

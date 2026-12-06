package docstest_test

import (
	jsonv2 "encoding/json/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	schemaFile   = "../../.schema/bootstrap-schema.json"
	guideRoot    = docsRoot + "/userguide"
	sectionConn  = "connection"
	sectionExp   = "exporter"
	sectionNotif = "notifier"
)

// guideKind is one kind of the bootstrap schema and the page of the user guide that describes it.
type guideKind struct {
	kind    string
	section string
	file    string
}

// guidePages is the one table of kind to page. Every kind of the schema has exactly one row here.
func guidePages() []guideKind {
	return []guideKind{
		{kind: "s3", section: sectionConn, file: "integrations/retrievers/aws-s3.md"},
		{kind: "file", section: sectionConn, file: "integrations/retrievers/file.md"},
		{kind: "http", section: sectionConn, file: "integrations/retrievers/http.md"},
		{kind: "github", section: sectionConn, file: "integrations/retrievers/github.md"},
		{kind: "gitlab", section: sectionConn, file: "integrations/retrievers/gitlab.md"},
		{kind: "bitbucket", section: sectionConn, file: "integrations/retrievers/bitbucket.md"},
		{kind: "googleStorage", section: sectionConn, file: "integrations/retrievers/google-cloud-storage.md"},
		{kind: "azureBlobStorage", section: sectionConn, file: "integrations/retrievers/azure-blob-storage.md"},
		{kind: "kubernetesConfigMap", section: sectionConn, file: "integrations/retrievers/kubernetes-configmap.md"},
		{kind: "redis", section: sectionConn, file: "integrations/retrievers/redis.md"},
		{kind: "valkey", section: sectionConn, file: "integrations/retrievers/valkey.md"},
		{kind: "mongodb", section: sectionConn, file: "integrations/retrievers/mongodb.md"},
		{kind: "postgresql", section: sectionConn, file: "integrations/retrievers/postgresql.md"},
		{kind: "dynamodb", section: sectionConn, file: "integrations/retrievers/dynamodb.md"},
		{kind: "kinesis", section: sectionConn, file: "integrations/exporters/aws-kinesis.md"},
		{kind: "sqs", section: sectionConn, file: "integrations/exporters/aws-sqs.md"},
		{kind: "redshift", section: sectionConn, file: "integrations/exporters/aws-redshift.md"},
		{kind: "file", section: sectionExp, file: "integrations/exporters/file.md"},
		{kind: "webhook", section: sectionExp, file: "integrations/exporters/webhook.md"},
		{kind: "log", section: sectionExp, file: "integrations/exporters/log.md"},
		{kind: "s3", section: sectionExp, file: "integrations/exporters/aws-s3.md"},
		{kind: "kinesis", section: sectionExp, file: "integrations/exporters/aws-kinesis.md"},
		{kind: "googleStorage", section: sectionExp, file: "integrations/exporters/google-cloud-storage.md"},
		{kind: "sqs", section: sectionExp, file: "integrations/exporters/aws-sqs.md"},
		{kind: "kafka", section: sectionExp, file: "integrations/exporters/kafka.md"},
		{kind: "pubsub", section: sectionExp, file: "integrations/exporters/google-cloud-pubsub.md"},
		{kind: "bigquery", section: sectionExp, file: "integrations/exporters/google-cloud-bigquery.md"},
		{kind: "redshift", section: sectionExp, file: "integrations/exporters/aws-redshift.md"},
		{kind: "azureBlobStorage", section: sectionExp, file: "integrations/exporters/azure-blob-storage.md"},
		{kind: "opentelemetry", section: sectionExp, file: "integrations/exporters/opentelemetry.md"},
		{kind: "valkey", section: sectionExp, file: "integrations/exporters/valkey.md"},
		{kind: "redis", section: sectionExp, file: "integrations/exporters/redis.md"},
		{kind: "postgresql", section: sectionExp, file: "integrations/exporters/postgresql.md"},
		{kind: "mongodb", section: sectionExp, file: "integrations/exporters/mongodb.md"},
		{kind: "dynamodb", section: sectionExp, file: "integrations/exporters/dynamodb.md"},
		{kind: "slack", section: sectionNotif, file: "integrations/notifiers/slack.md"},
		{kind: "microsoftteams", section: sectionNotif, file: "integrations/notifiers/microsoft-teams.md"},
		{kind: "webhook", section: sectionNotif, file: "integrations/notifiers/webhook.md"},
		{kind: "discord", section: sectionNotif, file: "integrations/notifiers/discord.md"},
	}
}

type enumProperty struct {
	Enum []string `json:"enum"`
}

type schemaDef struct {
	Properties struct {
		Type enumProperty `json:"type"`
		Kind enumProperty `json:"kind"`
	} `json:"properties"`
	OneOf []struct {
		Ref string `json:"$ref"`
	} `json:"oneOf"`
}

// schemaKinds reads the kinds of each section from the bootstrap schema: the `type` of every connection, the `kind`
// of every exporter and the `kind` of every notifier.
func schemaKinds(t *testing.T) map[string][]string {
	t.Helper()

	raw, err := os.ReadFile(schemaFile)
	require.NoError(t, err)

	var doc struct {
		Defs map[string]schemaDef `json:"$defs"`
	}

	require.NoError(t, jsonv2.Unmarshal(raw, &doc, jsonkit.Lenient()))

	conns := make([]string, 0, len(doc.Defs["Connection"].OneOf))

	for _, ref := range doc.Defs["Connection"].OneOf {
		def, ok := doc.Defs[filepath.Base(ref.Ref)]
		require.True(t, ok, ref.Ref)
		require.Len(t, def.Properties.Type.Enum, 1, ref.Ref)

		conns = append(conns, def.Properties.Type.Enum[0])
	}

	return map[string][]string{
		sectionConn:  conns,
		sectionExp:   doc.Defs["Exporter"].Properties.Kind.Enum,
		sectionNotif: doc.Defs["Notifier"].Properties.Kind.Enum,
	}
}

// Every kind of the schema has a page of the guide.
func TestGuideHasAPageForEveryKind(t *testing.T) {
	t.Parallel()

	kinds := schemaKinds(t)

	for _, section := range []string{sectionConn, sectionExp, sectionNotif} {
		require.NotEmpty(t, kinds[section], section)

		for _, kind := range kinds[section] {
			t.Run(section+"/"+kind, func(t *testing.T) {
				t.Parallel()

				assert.Len(t, rowsOf(guidePages(), section, kind), 1,
					"%s %s: exactly one row in guidePages", section, kind)
			})
		}
	}
}

// Every row names a kind of the schema and a page that exists.
func TestGuidePagesExist(t *testing.T) {
	t.Parallel()

	kinds := schemaKinds(t)

	for _, row := range guidePages() {
		t.Run(row.section+"/"+row.kind, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, kinds[row.section], row.kind)

			info, err := os.Stat(filepath.Join(guideRoot, row.file))
			require.NoError(t, err)
			assert.False(t, info.IsDir())
		})
	}
}

// Every page is linked from the README of its section.
func TestGuideSectionReadmeLinksEveryPage(t *testing.T) {
	t.Parallel()

	for _, row := range guidePages() {
		t.Run(row.section+"/"+row.kind, func(t *testing.T) {
			t.Parallel()

			readme, err := os.ReadFile(filepath.Join(guideRoot, filepath.Dir(row.file), "README.md"))
			require.NoError(t, err)

			assert.Contains(t, string(readme), "]("+filepath.Base(row.file)+")")
		})
	}
}

func rowsOf(rows []guideKind, section, kind string) []guideKind {
	var out []guideKind

	for _, row := range rows {
		if row.section == section && row.kind == kind {
			out = append(out, row)
		}
	}

	return out
}

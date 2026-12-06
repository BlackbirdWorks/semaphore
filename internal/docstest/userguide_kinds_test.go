package docstest_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// guidePages is the one table of kind to page. A kind of a section that has a page is a row here; a row of
// `pendingKinds()` is removed when its page is written and its row is added here.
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
	}
}

// pendingKinds are the kinds whose page is not written yet. The exporter and notifier pages are added by the next
// change: it moves each kind from here to guidePages, and the list ends empty.
func pendingKinds() []guideKind {
	return []guideKind{
		{kind: "kinesis", section: sectionConn},
		{kind: "sqs", section: sectionConn},
		{kind: "redshift", section: sectionConn},
		{kind: "file", section: sectionExp},
		{kind: "webhook", section: sectionExp},
		{kind: "log", section: sectionExp},
		{kind: "s3", section: sectionExp},
		{kind: "kinesis", section: sectionExp},
		{kind: "googleStorage", section: sectionExp},
		{kind: "sqs", section: sectionExp},
		{kind: "kafka", section: sectionExp},
		{kind: "pubsub", section: sectionExp},
		{kind: "bigquery", section: sectionExp},
		{kind: "redshift", section: sectionExp},
		{kind: "azureBlobStorage", section: sectionExp},
		{kind: "opentelemetry", section: sectionExp},
		{kind: "valkey", section: sectionExp},
		{kind: "slack", section: sectionNotif},
		{kind: "microsoftteams", section: sectionNotif},
		{kind: "webhook", section: sectionNotif},
		{kind: "discord", section: sectionNotif},
	}
}

type schemaDef struct {
	Properties map[string]struct {
		Enum []any `json:"enum"`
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

	require.NoError(t, json.Unmarshal(raw, &doc))

	conns := make([]string, 0, len(doc.Defs["Connection"].OneOf))

	for _, ref := range doc.Defs["Connection"].OneOf {
		def, ok := doc.Defs[filepath.Base(ref.Ref)]
		require.True(t, ok, ref.Ref)
		require.Len(t, def.Properties["type"].Enum, 1, ref.Ref)

		kind, isText := def.Properties["type"].Enum[0].(string)
		require.True(t, isText, ref.Ref)

		conns = append(conns, kind)
	}

	return map[string][]string{
		sectionConn:  conns,
		sectionExp:   texts(t, doc.Defs["Exporter"].Properties["kind"].Enum),
		sectionNotif: texts(t, doc.Defs["Notifier"].Properties["kind"].Enum),
	}
}

// Every kind of the schema has a page of the guide, or is listed as not written yet.
func TestGuideHasAPageForEveryKind(t *testing.T) {
	t.Parallel()

	kinds := schemaKinds(t)

	for _, section := range []string{sectionConn, sectionExp, sectionNotif} {
		require.NotEmpty(t, kinds[section], section)

		for _, kind := range kinds[section] {
			t.Run(section+"/"+kind, func(t *testing.T) {
				t.Parallel()

				pages := rowsOf(guidePages(), section, kind)
				pending := rowsOf(pendingKinds(), section, kind)

				assert.Len(t, append(pages, pending...), 1,
					"%s %s: exactly one row, in guidePages or pendingKinds", section, kind)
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

	for _, row := range pendingKinds() {
		assert.Contains(t, kinds[row.section], row.kind, "pending row of an unknown kind")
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

func texts(t *testing.T, values []any) []string {
	t.Helper()

	out := make([]string, 0, len(values))

	for _, value := range values {
		text, ok := value.(string)
		require.True(t, ok, "%v", value)

		out = append(out, text)
	}

	return out
}

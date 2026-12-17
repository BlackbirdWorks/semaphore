package shared_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever/shared"
)

// benchDocument is a flag of the size a store holds.
const benchDocument = `{"variations":{"enabled":true,"disabled":false,"blue":"#0000ff","limit":100},` +
	`"targeting":[{"query":"beta eq true","variation":"enabled"},` +
	`{"query":"plan in [\"pro\",\"team\"]","percentage":{"enabled":30,"disabled":70}}],` +
	`"defaultRule":{"variation":"disabled"},` +
	`"metadata":{"owner":"growth","ticket":"FF-1042","tags":["web","checkout"]},"disable":false}`

// BenchmarkFlagDocument is the document as handed on now, in canonical form.
func BenchmarkFlagDocument(b *testing.B) {
	raw := []byte(benchDocument)

	b.ReportAllocs()

	for b.Loop() {
		_, err := shared.FlagDocument(raw, false)
		require.NoError(b, err)
	}
}

// BenchmarkFlagDocumentOldPipeline is the lenient tree written out again, as the retrievers did before.
func BenchmarkFlagDocumentOldPipeline(b *testing.B) {
	b.ReportAllocs()

	for b.Loop() {
		_, err := oldPipeline(benchDocument, false)
		require.NoError(b, err)
	}
}

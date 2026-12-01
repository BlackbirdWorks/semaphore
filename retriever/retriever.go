package retriever

import (
	"context"
	"errors"
	"log"
	"log/slog"
)

// ErrEmptyContent is reported when, on a refresh, a retriever returns no bytes or only white space, or content
// that decodes to no document at all (YAML or JSON: only comments, `---`, `null`, a byte order mark). An empty
// read is the signature of a source that is being rewritten, so the manager keeps the current flags and
// retries on the next refresh. An explicitly empty document (`{}`, or in TOML a file of only comments) still
// means "no flags". The check applies to each retriever result before the merge: one empty retriever fails
// the whole refresh.
var ErrEmptyContent = errors.New("the retriever returned empty content, keeping the current flags")

// Retriever is the interface to create a Retriever to load you flags.
type Retriever interface {
	// Retrieve function is supposed to load the file and to return a []byte of your flag configuration file.
	Retrieve(ctx context.Context) ([]byte, error)
}

// FormatHinter is an optional interface a Retriever can implement to declare
// the format of the bytes it returns from Retrieve. When implemented, the
// manager uses this hint to pick the right parser instead of the global
// FileFormat configuration, avoiding unnecessary YAML parsing of JSON data.
//
// Returned values follow the same convention as ffclient.Config.FileFormat:
// "json", "yaml", or "toml" (case-insensitive).
type FormatHinter interface {
	OutputFormat() string
}

// InitializableRetrieverLegacy is an extended version of the retriever that can be initialized and shutdown.
type InitializableRetrieverLegacy interface {
	CommonInitializableRetriever
	Init(ctx context.Context, logger *log.Logger) error
}

// InitializableRetriever is an extended version of the retriever that can be initialized and shutdown.
type InitializableRetriever interface {
	CommonInitializableRetriever
	Init(ctx context.Context, logger *slog.Logger) error
}

// InitializableRetrieverWithFlagset is an extended version of the retriever that can be initialized and shutdown.
// It is used to initialize the retriever with a specific flagset.
type InitializableRetrieverWithFlagset interface {
	CommonInitializableRetriever
	Init(ctx context.Context, logger *slog.Logger, flagset *string) error
}

// CommonInitializableRetriever is the common interface for all versions of
// retrievers that can be initialized and shutdown.
type CommonInitializableRetriever interface {
	Retriever
	Shutdown(ctx context.Context) error
	Status() Status
}

// Status is the status of the retriever.
// It can be used to check if the retriever is ready to be used.
// If not ready, we wi will not use it.
type Status = string

const (
	// RetrieverReady is the status when the retriever is ready to be used.
	RetrieverReady Status = "READY"
	// RetrieverNotReady is the status when the retriever is not ready yet to be used.
	RetrieverNotReady Status = "NOT_READY"
	// RetrieverError is the status when the retriever is in error.
	RetrieverError Status = "ERROR"
)

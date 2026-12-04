package retriever

import (
	"context"
	"errors"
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

// InitializableRetriever is the one interface of a retriever that has a lifecycle: it is initialised before its first
// Retrieve, reports whether it may be used and is shut down at the end. A retriever that needs none of this
// implements [Retriever] only; it is then initialised and shut down by doing nothing, and is always ready.
type InitializableRetriever interface {
	Retriever
	// Init prepares the retriever. It logs through logger. The flagset is the name of the flag set that the retriever
	// loads for, or nil when it has none; a retriever that does not use it ignores it.
	Init(ctx context.Context, logger *slog.Logger, flagset *string) error
	// Shutdown releases what Init acquired.
	Shutdown(ctx context.Context) error
	// Status tells whether the retriever may be used: a retriever that is not ready is skipped.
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

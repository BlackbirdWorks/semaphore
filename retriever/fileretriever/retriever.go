package fileretriever

import (
	"context"
	"fmt"
	"io/fs"

	"github.com/blackbirdworks/semaphore/retriever/shared"
)

// ErrUnstable is returned when the file changed while it was being read (an in-place rewrite): the content
// read may be partial, so it is not returned. Retry on the next refresh.
var ErrUnstable = shared.ErrUnstable

// Retriever is a configuration struct for a local flat file.
type Retriever struct {
	// FS, when set, is used to open Path instead of the operating system (Path is then relative to FS).
	// It is a seam for tests that need a writer acting in the middle of a read. It is not read from any
	// configuration file; leave it nil to read from the operating system.
	FS fs.FS
	// Path is the location of the flag file.
	Path string
}

// Retrieve reads the file and returns the content. It compares the size and the modification time of the
// open file before and after the read, and returns ErrUnstable when they differ or when the number of bytes
// read is not the size of a regular file: a writer was rewriting the file in place.
func (r *Retriever) Retrieve(_ context.Context) ([]byte, error) {
	content, err := shared.ReadFile(r.FS, r.Path)
	if err != nil {
		return nil, fmt.Errorf("file retriever: %w", err)
	}

	return content, nil
}

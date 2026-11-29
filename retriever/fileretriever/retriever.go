package fileretriever

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
)

// ErrUnstable is returned when the file changed while it was being read (an in-place rewrite): the content
// read may be partial, so it is not returned. Retry on the next refresh.
var ErrUnstable = errors.New("the file changed while it was being read")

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
	file, err := r.open()
	if err != nil {
		return nil, err
	}

	defer func() { _ = file.Close() }()

	before, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("reading the file: %w", err)
	}

	content, err := io.ReadAll(file)
	if err != nil {
		return nil, fmt.Errorf("reading the file: %w", err)
	}

	after, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("reading the file: %w", err)
	}

	if before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) ||
		(after.Mode().IsRegular() && int64(len(content)) != after.Size()) {
		return nil, fmt.Errorf("reading the file: %w", ErrUnstable)
	}

	return content, nil
}

func (r *Retriever) open() (fs.File, error) {
	var (
		file fs.File
		err  error
	)

	if r.FS != nil {
		file, err = r.FS.Open(r.Path)
	} else {
		file, err = os.Open(r.Path)
	}

	if err != nil {
		return nil, fmt.Errorf("reading the file: %w", err)
	}

	return file, nil
}

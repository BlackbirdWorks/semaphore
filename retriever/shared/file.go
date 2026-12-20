package shared

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// ErrUnstable is returned when the file changed while it was being read (an in-place rewrite): the content
// read may be partial, so it is not returned. Retry on the next refresh.
var ErrUnstable = errors.New("the file changed while it was being read")

// ReadFile reads the file at path, from fsys when it is not nil (path is then relative to fsys) and from the operating
// system otherwise. It compares the size and the modification time of the open file before and after the read, and
// returns [ErrUnstable] when they differ or when the number of bytes read is not the size of a regular file: a writer
// was rewriting the file in place.
func ReadFile(fsys fs.FS, path string) ([]byte, error) {
	file, err := open(fsys, path)
	if err != nil {
		return nil, err
	}

	defer func() { errlog.Warn(context.Background(), "Close", file.Close()) }()

	before, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("reading the file: %w", err)
	}

	content, err := boundedio.Read(file, MaxBodyBytes)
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

func open(fsys fs.FS, path string) (fs.File, error) {
	var (
		file fs.File
		err  error
	)

	if fsys != nil {
		file, err = fsys.Open(path)
	} else {
		file, err = os.Open(path) //nolint:gosec // operator-configured path
	}

	if err != nil {
		return nil, fmt.Errorf("reading the file: %w", err)
	}

	return file, nil
}

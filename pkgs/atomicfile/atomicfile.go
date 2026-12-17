// Package atomicfile writes a file so that a reader sees the old content or the new one, never a part of it.
package atomicfile

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// Write writes data to path through a temporary file of the same directory that it renames over path, so that a
// failure leaves path as it was and leaves no temporary file behind. The file at path has the mode perm afterwards
// (an existing file does not keep its own mode). A path that is a symbolic link is replaced by a regular file, not
// written through, and a directory that cannot be written to cannot take the file even when the file itself could
// be written.
func Write(path string, data []byte, perm fs.FileMode) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		// the same words as [os.WriteFile] gives for a path it cannot open: the name of the target, not of the
		// temporary file
		if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
			return &fs.PathError{Op: "open", Path: path, Err: pathErr.Err}
		}

		return fmt.Errorf("create the temporary file: %w", err)
	}

	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()

	_, err = tmp.Write(data)
	if err != nil {
		return fmt.Errorf("write the temporary file: %w", err)
	}

	err = tmp.Chmod(perm)
	if err != nil {
		return fmt.Errorf("set the mode of the temporary file: %w", err)
	}

	err = tmp.Sync()
	if err != nil {
		return fmt.Errorf("sync the temporary file: %w", err)
	}

	err = tmp.Close()
	if err != nil {
		return fmt.Errorf("close the temporary file: %w", err)
	}

	err = os.Rename(tmp.Name(), path)
	if err != nil {
		return fmt.Errorf("replace the file: %w", err)
	}

	return nil
}

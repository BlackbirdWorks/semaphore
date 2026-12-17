// Package atomicfile writes a file so that a reader sees the old content or the new one, never a part of it.
package atomicfile

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// staleAfter is the age from which a temporary file of an earlier write is taken for a leftover of a killed process
// and removed (a younger one may belong to a writer that is still running).
const staleAfter = time.Hour

// Write writes data to path through a temporary file of the same directory that it renames over path, so that a
// failure leaves path as it was and leaves no temporary file behind. The file keeps the mode of the file that it
// replaces; a new file gets perm (less the umask, as [os.WriteFile] does). A path that is a symbolic link is written
// through: the link stays and the file it points to is replaced. A directory that cannot take a new file does not
// stop the write of an existing file that can be written: the data is then written in place, which is not atomic.
// Each call removes the temporary files of this target that a killed process left more than an hour ago.
func Write(path string, data []byte, perm fs.FileMode) (err error) {
	path = resolve(path)
	dir, base := filepath.Dir(path), filepath.Base(path)

	mode, exists := existingMode(path, perm)

	tmp, err := createTemp(dir, base, perm)
	if err != nil {
		if exists && errors.Is(err, fs.ErrPermission) {
			return writeInPlace(path, data)
		}

		return createError(path, err)
	}

	removeStale(tmp, dir, base)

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

	if exists {
		err = tmp.Chmod(mode)
		if err != nil {
			return fmt.Errorf("set the mode of the temporary file: %w", err)
		}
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

// existingMode is the mode of the regular file at path, or perm when there is none.
func existingMode(path string, perm fs.FileMode) (fs.FileMode, bool) {
	info, err := os.Stat(path)
	if err == nil && info.Mode().IsRegular() {
		return info.Mode().Perm(), true
	}

	return perm, false
}

// createError gives the words of [os.WriteFile] for a path it cannot open: the name of the target, not of the
// temporary file.
func createError(path string, err error) error {
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
		return &fs.PathError{Op: "open", Path: path, Err: pathErr.Err}
	}

	return fmt.Errorf("create the temporary file: %w", err)
}

// resolve returns the file that a symbolic link at path points to, and path itself for anything else.
func resolve(path string) string {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&fs.ModeSymlink == 0 {
		return path
	}

	target, err := filepath.EvalSymlinks(path)
	if err != nil {
		return path
	}

	return target
}

func writeInPlace(path string, data []byte) error {
	err := os.WriteFile(path, data, 0o600)
	if err != nil {
		return fmt.Errorf("write the file in place: %w", err)
	}

	return nil
}

// tempPrefix is the start of the names of the temporary files of a target.
func tempPrefix(base string) string { return "." + base + ".tmp-" }

// createTemp creates the temporary file of a target under a name that holds the process id and a random part, so
// that two writers never share one.
func createTemp(dir, base string, perm fs.FileMode) (*os.File, error) {
	for range 16 {
		var raw [4]byte

		_, err := rand.Read(raw[:])
		if err != nil {
			return nil, fmt.Errorf("random name: %w", err)
		}

		name := tempPrefix(base) + strconv.Itoa(os.Getpid()) + "-" + hex.EncodeToString(raw[:])

		file, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
		if errors.Is(err, fs.ErrExist) {
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("%w", err)
		}

		return file, nil
	}

	return nil, fmt.Errorf("create the temporary file: %w", fs.ErrExist)
}

// tempSuffix matches the part of a temporary name after [tempPrefix]: the process id and eight hex digits.
var tempSuffix = regexp.MustCompile(`^\d+-[0-9a-f]{8}$`)

// removeStale removes the temporary files of the target that are older than [staleAfter], by the time of the file
// system: the age is measured against the time of the new temporary file. Only a name that this package gives to a
// temporary file of this very target is touched.
func removeStale(fresh *os.File, dir, base string) {
	now, err := fresh.Stat()
	if err != nil {
		return
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}

	prefix, own := tempPrefix(base), filepath.Base(fresh.Name())

	for _, entry := range entries {
		rest, ok := strings.CutPrefix(entry.Name(), prefix)
		if !ok || !tempSuffix.MatchString(rest) || !entry.Type().IsRegular() || entry.Name() == own {
			continue
		}

		info, infoErr := entry.Info()
		if infoErr != nil || now.ModTime().Sub(info.ModTime()) < staleAfter {
			continue
		}

		_ = os.Remove(filepath.Join(dir, entry.Name()))
	}
}

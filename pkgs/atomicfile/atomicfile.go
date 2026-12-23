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
	"unicode/utf8"
)

// staleAfter is the age from which a temporary file of an earlier write is taken for a leftover of a killed process
// and removed (a younger one may belong to a writer that is still running).
const staleAfter = time.Hour

// maxBase is the most bytes of the target name that a temporary name holds.
const maxBase = 100

// existingTempPerm is the mode used when staging a replacement for an existing file before copying its mode.
const existingTempPerm fs.FileMode = 0o600

// tempSuffix matches the part of a temporary name after [tempPrefix]: the process id and eight hex digits.
var tempSuffix = regexp.MustCompile(`^\d+-[0-9a-f]{8}$`)

// Write writes data to path through a temporary file of the same directory that it renames over path, so that a
// failure leaves path as it was and leaves no temporary file behind. The file keeps the mode of the file that it
// replaces; a new file gets perm (less the umask, as [os.WriteFile] does). A path that is a symbolic link is written
// through: the link stays and the file it points to is replaced.
//
// The atomic path is used only when the resolved target is an existing regular file or does not exist, and the
// temporary file can be created beside it. In every other case (a FIFO or device, a dangling link, a directory that
// cannot take a new file) the data is written in place exactly as [os.WriteFile] does, which follows links and feeds
// a FIFO; that is not atomic. Each call removes the temporary files of this target that a killed process left more
// than an hour ago.
func Write(path string, data []byte, perm fs.FileMode) (err error) {
	path, atomic := resolve(path)
	if !atomic {
		return writeInPlace(path, data, perm)
	}

	dir, base := filepath.Dir(path), filepath.Base(path)

	mode, exists := existingMode(path, perm)

	createPerm := perm
	if exists {
		createPerm = existingTempPerm
	}

	tmp, err := createTemp(dir, base, createPerm)
	if err != nil {
		return writeInPlace(path, data, perm)
	}

	removeStale(tmp, dir, base)

	defer func() {
		if err != nil {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = tmp.Close()
			//nolint:errcheck // best-effort temp file/directory cleanup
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

// resolve returns the file that a symbolic link at path points to, and path itself for anything else. The second
// result is true when the target is an existing regular file or does not exist, so that it can be replaced.
func resolve(path string) (string, bool) {
	info, err := os.Lstat(path)
	if err == nil && info.Mode()&fs.ModeSymlink != 0 {
		target, evalErr := filepath.EvalSymlinks(path)
		if evalErr != nil {
			return path, false // a dangling link: the write creates the file it points to
		}

		path = target
	}

	info, err = os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return path, true
	}

	return path, err == nil && info.Mode().IsRegular()
}

func writeInPlace(path string, data []byte, perm fs.FileMode) error {
	err := os.WriteFile(path, data, perm)
	if err != nil {
		return fmt.Errorf("write in place: %w", err)
	}

	return nil
}

// tempPrefix is the start of the names of the temporary files of a target.
// The part of the base name that it holds is cut to [maxBase] bytes, so that the name fits the limit of the file
// system, and never inside a character: a name that is not valid UTF-8 is refused by some file systems.
func tempPrefix(base string) string {
	cut := min(len(base), maxBase)
	for cut > 0 && cut < len(base) && !utf8.RuneStart(base[cut]) {
		cut--
	}

	return "." + base[:cut] + ".tmp-"
}

// legacyTempPrefix is the start of the temporary names that earlier versions gave: the base name cut at [maxBase]
// bytes, even inside a character. Files of that name that a killed process left are still to be removed, so the
// cleanup knows both; only a name cut inside a character differs from [tempPrefix].
func legacyTempPrefix(base string) string { return "." + base[:min(len(base), maxBase)] + ".tmp-" }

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

		file, err := os.OpenFile( //nolint:gosec // operator-configured path
			filepath.Join(dir, name),
			os.O_RDWR|os.O_CREATE|os.O_EXCL,
			perm,
		)
		if errors.Is(err, fs.ErrExist) {
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("create temporary file: %w", err)
		}

		return file, nil
	}

	return nil, fmt.Errorf("create the temporary file: %w", fs.ErrExist)
}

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

	prefix, legacy, own := tempPrefix(base), legacyTempPrefix(base), filepath.Base(fresh.Name())

	for _, entry := range entries {
		rest, ok := strings.CutPrefix(entry.Name(), prefix)
		if !ok {
			rest, ok = strings.CutPrefix(entry.Name(), legacy)
		}

		if !ok || !tempSuffix.MatchString(rest) || !entry.Type().IsRegular() || entry.Name() == own {
			continue
		}

		info, infoErr := entry.Info()
		if infoErr != nil || now.ModTime().Sub(info.ModTime()) < staleAfter {
			continue
		}

		//nolint:errcheck // best-effort temp file/directory cleanup
		_ = os.Remove(filepath.Join(dir, entry.Name()))
	}
}

package manifestreader

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
)

var _ Lister = (*FileStore)(nil)

// List implements [Lister]: the regular files and symbolic links below the directory part of req.Prefix whose key
// starts with req.Prefix. The marker of an entry is its size and modification time, so a listing reads no file.
// A symbolic link to a directory is not followed (a link loop cannot make the listing run for ever); a link to a
// file is listed, and a Get refuses it when it leaves the root, as for any key. A missing directory is an empty
// listing.
func (s *FileStore) List(ctx context.Context, req ListRequest) ([]ListEntry, error) {
	err := ctx.Err()
	if err != nil {
		return nil, interrupted(err)
	}

	root, err := OpenFileRoot(s.root)
	if err != nil {
		return nil, classifyFileError(err)
	}

	defer func() { _ = root.Close() }()

	start := "."
	if slash := strings.LastIndex(req.Prefix, "/"); slash >= 0 {
		start = cmp.Or(strings.TrimSuffix(req.Prefix[:slash], "/"), ".")
	}

	if !fs.ValidPath(start) {
		return nil, &FetchError{Err: ErrKeyRefused, Reason: ReasonDenied}
	}

	var entries []ListEntry

	walkErr := fs.WalkDir(root.FS(), start, func(key string, entry fs.DirEntry, err error) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("list: %w", ctxErr)
		}

		if err != nil || entry.IsDir() || !strings.HasPrefix(key, req.Prefix) {
			return err
		}

		if len(entries) >= req.Limit {
			return ErrTooManyKeys
		}

		item, keep, itemErr := listItem(root, key, entry)
		if itemErr == nil && keep {
			entries = append(entries, item)
		}

		return itemErr
	})

	switch {
	case walkErr == nil, errors.Is(walkErr, fs.ErrNotExist):
		return entries, nil
	case errors.Is(walkErr, ErrTooManyKeys):
		return nil, ErrTooManyKeys
	}

	return nil, fileFailure(ctx, walkErr)
}

// listItem describes one file of a listing. A link is described by what it points to; a link to a directory is left
// out, and a link that cannot be resolved is listed so that a Get refuses it by name.
func listItem(root *os.Root, key string, entry fs.DirEntry) (ListEntry, bool, error) {
	info, err := entry.Info()
	if err != nil {
		return ListEntry{}, false, fmt.Errorf("stat: %w", err)
	}

	if info.Mode()&fs.ModeSymlink != 0 {
		resolved, statErr := root.Stat(key)

		switch {
		case statErr != nil:
			return ListEntry{Key: key, Marker: "unresolved-link"}, true, nil
		case resolved.IsDir():
			return ListEntry{}, false, nil
		}

		info = resolved
	}

	marker := strconv.FormatInt(info.Size(), 10) + "/" + strconv.FormatInt(info.ModTime().UnixNano(), 10)

	return ListEntry{Key: key, Size: info.Size(), Marker: marker}, true, nil
}

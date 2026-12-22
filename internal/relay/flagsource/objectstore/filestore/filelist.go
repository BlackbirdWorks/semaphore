package filestore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// errPageFull stops the walk: the page has its keys and there is one more.
var errPageFull = errors.New("objectstore: the page is full")

var _ objectstore.Lister = (*Store)(nil)

// listWalk is the state of one listing: the entries found so far.
type listWalk struct {
	root    *os.Root
	entries []objectstore.ListEntry
	start   string
	req     objectstore.ListRequest
	limit   int
}

// List implements [objectstore.Lister]: the regular files and symbolic links below the directory part of req.Prefix
// whose key starts with req.Prefix. The marker of an entry is its size and modification time, so a listing reads no
// file. A symbolic link to a directory is not followed (a link loop cannot make the listing run for ever); a link to a
// file is listed, and a Get refuses it when it leaves the root, as for any key. A missing directory is an empty
// listing. The entries are sorted by key; a page is the next Limit keys after the token (the last key of the page
// before), and the walk stops once it found one key more than the page, so a large directory costs one page.
func (s *Store) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	err := ctx.Err()
	if err != nil {
		return objectstore.ListPage{}, fmt.Errorf("list files: %w", storekit.Interrupted(err))
	}

	root, err := OpenFileRoot(s.root)
	if err != nil {
		return objectstore.ListPage{}, classifyFileError(err)
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = root.Close() }()

	start := "."
	if slash := strings.LastIndex(req.Prefix, "/"); slash >= 0 {
		start = cmp.Or(strings.TrimSuffix(req.Prefix[:slash], "/"), ".")
	}

	if !fs.ValidPath(start) {
		return objectstore.ListPage{}, &objectstore.FetchError{Err: ErrKeyRefused, Reason: objectstore.ReasonDenied}
	}

	walk := &listWalk{root: root, start: start, req: req, limit: objectstore.PageSize(req.Limit)}

	walkErr := fs.WalkDir(root.FS(), start, func(key string, entry fs.DirEntry, err error) error {
		ctxErr := ctx.Err()
		if ctxErr != nil {
			return fmt.Errorf("list: %w", ctxErr)
		}

		return walk.visit(key, entry, err)
	})

	switch {
	case walkErr == nil, errors.Is(walkErr, fs.ErrNotExist):
		return objectstore.ListPage{Entries: walk.entries}, nil
	case errors.Is(walkErr, errPageFull):
		return objectstore.ListPage{Entries: walk.entries, Next: walk.entries[len(walk.entries)-1].Key}, nil
	}

	return objectstore.ListPage{}, fileFailure(ctx, walkErr)
}

// visit is the function of [fs.WalkDir].
func (w *listWalk) visit(key string, entry fs.DirEntry, err error) error {
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) && key != w.start {
			// A child entry or subdirectory vanished between ReadDir and visit; skip it instead of aborting the walk.
			return nil
		}

		return err
	}

	if entry.IsDir() && key != w.start && w.skipDir(key) {
		return fs.SkipDir
	}

	if entry.IsDir() || !strings.HasPrefix(key, w.req.Prefix) || key <= w.req.Token {
		return nil
	}

	return w.collect(key, entry)
}

func (w *listWalk) collect(key string, entry fs.DirEntry) error {
	item, keep, itemErr := listItem(w.root, key, entry)
	if itemErr != nil {
		return itemErr
	}

	if !keep {
		return nil
	}

	if len(w.entries) >= w.limit {
		return errPageFull
	}

	w.entries = append(w.entries, item)

	return nil
}

// skipDir reports whether no descendant of key can appear in the listing.
func (w *listWalk) skipDir(key string) bool {
	dirPrefix := key + "/"
	matchesPrefix := strings.HasPrefix(dirPrefix, w.req.Prefix)

	if w.req.Delimiter == "/" && matchesPrefix {
		// a folder below the one listed: its keys have a slash after the prefix
		return true
	}

	if !matchesPrefix && !strings.HasPrefix(w.req.Prefix, dirPrefix) {
		return true
	}

	return w.req.Token != "" && dirPrefix <= w.req.Token && !strings.HasPrefix(w.req.Token, dirPrefix)
}

// listItem describes one file of a listing. A link is described by what it points to; a link to a directory is left
// out, and a link that cannot be resolved is listed so that a Get refuses it by name.
func listItem(root *os.Root, key string, entry fs.DirEntry) (objectstore.ListEntry, bool, error) {
	info, err := entry.Info()
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return objectstore.ListEntry{}, false, nil
		}

		return objectstore.ListEntry{}, false, fmt.Errorf("stat: %w", err)
	}

	item, keep := describeInfo(root, key, info)

	return item, keep, nil
}

// describeInfo is the entry of a listing for a file whose own information is info (a link is described by what it
// points to).
func describeInfo(root *os.Root, key string, info fs.FileInfo) (objectstore.ListEntry, bool) {
	if info.Mode()&fs.ModeSymlink != 0 {
		resolved, found := statLink(root, key)

		switch {
		case !found:
			return objectstore.ListEntry{Key: key, Marker: "unresolved-link"}, true
		case resolved.IsDir():
			return objectstore.ListEntry{}, false
		}

		info = resolved
	}

	return objectstore.ListEntry{
		Key:      key,
		Size:     info.Size(),
		Marker:   markerOf(info),
		Modified: info.ModTime().UTC(),
	}, true
}

// markerOf is the marker of a file as a listing gives it: its size and its modification time.
func markerOf(info fs.FileInfo) string {
	return strconv.FormatInt(info.Size(), 10) + "/" + strconv.FormatInt(info.ModTime().UnixNano(), 10)
}

// CanHead implements [objectstore.Lister]: a local file has a stat.
func (*Store) CanHead() bool { return true }

// Head implements [objectstore.Lister] with one stat: the entry is the one that List gives for the key. A directory,
// and a link to one, is not a key ([objectstore.ErrNotFound]).
func (s *Store) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	err := ctx.Err()
	if err != nil {
		return objectstore.ListEntry{}, fmt.Errorf("head file: %w", storekit.Interrupted(err))
	}

	if !storekit.ValidKey(key) {
		return objectstore.ListEntry{}, &objectstore.FetchError{Err: ErrKeyRefused, Reason: objectstore.ReasonDenied}
	}

	root, err := OpenFileRoot(s.root)
	if err != nil {
		return objectstore.ListEntry{}, classifyFileError(err)
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = root.Close() }()

	info, err := root.Lstat(FileKeyPath(key))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return objectstore.ListEntry{}, objectstore.ErrNotFound
		}

		return objectstore.ListEntry{}, fileFailure(ctx, err)
	}

	if info.IsDir() {
		return objectstore.ListEntry{}, objectstore.ErrNotFound
	}

	item, keep := describeInfo(root, key, info)
	if !keep {
		return objectstore.ListEntry{}, objectstore.ErrNotFound
	}

	return item, nil
}

// statLink describes what the link at key points to inside the root, and whether it resolves.
func statLink(root *os.Root, key string) (fs.FileInfo, bool) {
	info, err := root.Stat(key)

	return info, err == nil
}

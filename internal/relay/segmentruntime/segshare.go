package segmentruntime

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
)

// A flag set that keeps its flags and one that follows the file each have a binding of the same segments. What both
// serve the same way is read from the store once: the two are polled in one pass, which remembers what it has read.

// readID is a version key as a binding reads it: of one segment, with one identity of its definition.
type readID struct{ name, id string }

type readToken struct {
	err   error
	token string
}

// passShare is what one pass of a connection has read already.
type passShare struct {
	versions map[readID]readToken
	holders  map[*snapshot.Holder]bool
}

// sharedVersioner reads each declared version key once in a pass.
type sharedVersioner struct {
	bind  *segBinding
	share *passShare
}

func newPassShare() *passShare {
	return &passShare{versions: map[readID]readToken{}, holders: map[*snapshot.Holder]bool{}}
}

// Version implements the versioner of the segment store. A version that comes from the metadata of the writer is not
// remembered, nor one of a store whose provider acts on what it reads: each provider reads its own.
func (v sharedVersioner) Version(ctx context.Context, name string) (string, error) {
	if v.share == nil || v.bind.ownVersions || !v.bind.versionKeys[name] {
		token, err := v.bind.versioner.Version(ctx, name)
		if err != nil {
			return "", fmt.Errorf("read the version of %q: %w", name, err)
		}

		return token, nil
	}

	key := readID{name: name, id: v.bind.ids[name]}

	read, ok := v.share.versions[key]
	if !ok {
		read.token, read.err = v.bind.versioner.Version(ctx, name)
		v.share.versions[key] = read
	}

	if read.err != nil {
		return read.token, fmt.Errorf("read the version of %q: %w", name, read.err)
	}

	return read.token, nil
}

// sharesVersionKey reports whether both bindings read a version key that they declare the same way.
func (b *segBinding) sharesVersionKey(other *segBinding) bool {
	for name := range b.versionKeys {
		if other.versionKeys[name] && other.ids[name] == b.ids[name] {
			return true
		}
	}

	return false
}

// sharesHolder reports whether both bindings refresh one held set.
func (b *segBinding) sharesHolder(other *segBinding) bool {
	for name, holder := range b.holders {
		if other.holders[name] == holder {
			return true
		}
	}

	return false
}

// joinShared adds to the due bindings of a connection the ones that read something that a due one reads now, so that it
// is read once for both and their intervals run together from then on.
func joinShared(due, all []*segBinding, now time.Time) []*segBinding {
	nowNano := now.UnixNano()

	for _, b := range all {
		if slices.Contains(due, b) {
			continue
		}

		joined := false

		for _, lead := range due {
			if nowNano >= lead.lookupNext.Load() && b.sharesVersionKey(lead) {
				b.lookupNext.Store(0)

				joined = true
			}

			if nowNano >= lead.snapNext.Load() && b.sharesHolder(lead) {
				b.snapNext.Store(0)

				joined = true
			}
		}

		if joined {
			b.armed.Store(true)
			due = append(due, b)
		}
	}

	return due
}

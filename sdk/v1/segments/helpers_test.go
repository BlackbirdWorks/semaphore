package segments_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	segVIP       = "vip"
	segPlain     = "plain"
	segCats      = "cats"
	segNope      = "nope"
	segBare      = "bare"
	segFree      = "free"
	modeSnapshot = "snapshot"
	layoutSet    = "set"
	layoutKeys   = "keys"
	containsVIP  = "CONTAINS vip"
	applyCats    = "APPLY cats"
	applyPlain   = "APPLY plain"
	replaceVIP   = "REPLACE vip"
	vipKey       = "semaphore:segment:{vip}"
	vipVersion   = "semaphore:segment:vip:version"
	vipMeta      = "semaphore:segment:{vip}:meta"
	plainKey     = "semaphore:segment:{plain}"
	plainVers    = "semaphore:segment:plain:version"
	plainMeta    = "semaphore:segment:{plain}:meta"
	catsKey      = "semaphore:segment:cats:"
	catsMeta     = "semaphore:segment:{cats}:meta"
	otherToken   = "other"
	spacedA      = " A "
	newlineID    = "a\nb"
	tooLong      = "toolong"
	applyVIP     = "APPLY vip"
	announceVIP  = "ANNOUNCE " + vipVersion
	metaVIP      = "WRITEMETA " + vipMeta
)

func definitions() []segments.Definition {
	return []segments.Definition{
		{Name: segVIP, Mode: segments.ModeSnapshot, VersionKey: vipVersion},
		{Name: segPlain, Mode: segments.ModeLookup, VersionKey: plainVers},
		{Name: segCats, Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
		{Name: segBare, Mode: segments.ModeSnapshot},
		{Name: segFree, Mode: segments.ModeLookup},
	}
}

func refOf(name string) *store.Ref {
	switch name {
	case segPlain:
		return &store.Ref{Name: name, Key: plainKey, Layout: store.LayoutSet}
	case segCats:
		return &store.Ref{Name: name, Key: catsKey, Layout: store.LayoutKeys}
	case segBare, segFree:
		return &store.Ref{Name: name, Key: "semaphore:segment:{" + name + "}", Layout: store.LayoutSet}
	}

	return &store.Ref{Name: name, Key: vipKey, Layout: store.LayoutSet}
}

// instantCtx is the context of a call whose pauses between tries end at once.
func instantCtx(t *testing.T) context.Context {
	t.Helper()

	return segmentstest.WithInstantWaits(t.Context())
}

func newWriter(t *testing.T, mem store.Store, opts ...segments.Option) *segments.Writer {
	t.Helper()

	writer, err := segments.New(mem, definitions(), opts...)
	require.NoError(t, err)

	return writer
}

// markUnderLock sets a pending mark as the CLI import does: under the token of a lock that the caller holds (the
// lock is taken here and given back after the mark), not through a lock of the writer's own.
func markUnderLock(
	t *testing.T, backend store.Store, writer *segments.Writer, name string,
) (segments.PendingMark, error) {
	t.Helper()

	const owner = "mark-owner"

	held, err := backend.Lock(instantCtx(t), refOf(name), owner, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	defer func() { require.NoError(t, backend.Unlock(instantCtx(t), refOf(name), owner)) }()

	mark, err := writer.MarkPending(instantCtx(t), name, owner)
	if err != nil {
		return mark, fmt.Errorf("mark: %w", err)
	}

	return mark, nil
}

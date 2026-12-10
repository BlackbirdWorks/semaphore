package segments_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	vipKey      = "semaphore:segment:{vip}"
	vipVersion  = "semaphore:segment:vip:version"
	vipMeta     = "semaphore:segment:{vip}:meta"
	plainKey    = "semaphore:segment:{plain}"
	plainVers   = "semaphore:segment:plain:version"
	plainMeta   = "semaphore:segment:{plain}:meta"
	catsKey     = "semaphore:segment:cats:"
	catsMeta    = "semaphore:segment:{cats}:meta"
	otherToken  = "other"
	applyVIP    = "APPLY vip"
	announceVIP = "ANNOUNCE " + vipVersion
	metaVIP     = "WRITEMETA " + vipMeta
)

func definitions() []segments.Definition {
	return []segments.Definition{
		{Name: "vip", Mode: segments.ModeSnapshot, VersionKey: vipVersion},
		{Name: "plain", Mode: segments.ModeLookup, VersionKey: plainVers},
		{Name: "cats", Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
	}
}

func refOf(name string) *store.Ref {
	switch name {
	case "plain":
		return &store.Ref{Name: name, Key: plainKey, Layout: store.LayoutSet}
	case "cats":
		return &store.Ref{Name: name, Key: catsKey, Layout: store.LayoutKeys}
	}

	return &store.Ref{Name: name, Key: vipKey, Layout: store.LayoutSet}
}

func newWriter(t *testing.T, mem *segmentstest.Memory, opts ...segments.Option) *segments.Writer {
	t.Helper()

	opts = append([]segments.Option{segments.WithWait(instant)}, opts...)

	writer, err := segments.New(mem, definitions(), opts...)
	require.NoError(t, err)

	return writer
}


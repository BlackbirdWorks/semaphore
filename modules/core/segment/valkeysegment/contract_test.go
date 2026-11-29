package valkeysegment_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const (
	nameKeysLayout = "keys layout"
	shutdownBound  = 5 * time.Second
	// conformTimeout is the call timeout of the conformance run. PipeliningAuto sees the cancel of a caller only when
	// the deadline of the call passes (see Pipelining), so the case that cancels a held call ends by this timeout: it
	// must stay under the bound of the suite, and be far above the time that a starved machine needs to answer a
	// lookup of the stub. The default of 100 ms is a real-time race for that answer.
	conformTimeout = 2 * time.Second
)

// stubRacer makes a set of the stub server appear when the first command of a lookup has been served or queued.
type stubRacer struct{ srv *stubServer }

func (r stubRacer) LoadDuringLookup(seg string, members []string) {
	key := "seg:{" + seg + "}"

	r.srv.removeSet(key)

	var once sync.Once

	r.srv.OnCommand(func(string) {
		once.Do(func() { r.srv.setMembers(key, members...) })
	})
}

func TestProviderConformsOnTheStubServer(t *testing.T) {
	t.Parallel()

	layouts := []struct {
		name   string
		layout valkeysegment.Layout
	}{
		{name: "set layout", layout: valkeysegment.LayoutSet},
		{name: nameKeysLayout, layout: valkeysegment.LayoutKeys},
	}

	modes := []valkeysegment.Pipelining{
		valkeysegment.PipeliningAlways,
		valkeysegment.PipeliningAuto,
	}

	for _, tt := range layouts {
		for _, mode := range modes {
			t.Run(tt.name+"/"+string(mode), func(t *testing.T) {
				t.Parallel()

				segmenttest.Run(t, func(data segmenttest.Data) (segmenttest.Fixture, error) {
					srv := newStubServer(t)
					segs := map[string]valkeysegment.SegmentOptions{}

					for name, ids := range data {
						if tt.layout == valkeysegment.LayoutSet {
							segs[name] = valkeysegment.SegmentOptions{Key: "seg:{" + name + "}"}
							srv.setMembers("seg:{"+name+"}", ids...)

							continue
						}

						segs[name] = valkeysegment.SegmentOptions{
							Layout: valkeysegment.LayoutKeys,
							Key:    "seg:" + name + ":",
						}

						for _, id := range ids {
							srv.setKey("seg:" + name + ":" + id)
						}
					}

					prov, err := valkeysegment.Dial(
						srv.clientOption(),
						&valkeysegment.Options{
							MissingKey: valkeysegment.MissingUnknown,
							Segments:   segs,
							Pipelining: mode,
							Timeout:    conformTimeout,
						},
					)
					if err != nil {
						return segmenttest.Fixture{}, err
					}

					closeFixture := func() {
						srv.Release() // a held command must end before Shutdown waits for it

						ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
						defer cancel()

						_ = prov.Shutdown(ctx)
					}

					fixture := segmenttest.Fixture{
						Provider: prov,
						Missing:  segment.MissingUnknown,
						Backend:  srv,
						Close:    closeFixture,
					}

					if tt.layout == valkeysegment.LayoutSet {
						fixture.Racer = stubRacer{srv: srv}
					}

					return fixture, nil
				}, nil)
			})
		}
	}
}

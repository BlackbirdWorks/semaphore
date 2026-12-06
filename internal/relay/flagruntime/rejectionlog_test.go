package flagruntime_test

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

const rejectedMsg = "segments object rejected: its last good content stays"

var errVeto = errors.New("vetoed by the test")

type lockedLog struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *lockedLog) Write(data []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.Write(data)
}

func (l *lockedLog) count(msg string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return strings.Count(l.buf.String(), `"msg":"`+msg+`"`)
}

// A segments object that stays rejected is told once for its content, however many rounds meet it (a round that is not
// kept builds it again): another content is told, an accepted object is forgotten, and a rejection that returns is told.
func TestRejectedSegmentsObjectIsToldOncePerVersion(t *testing.T) {
	t.Parallel()

	logs := &lockedLog{}

	var refuse atomic.Bool

	refuse.Store(true)

	hooks := flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
		if refuse.Load() {
			return errVeto
		}

		return nil
	}}
	rig := newRigLogger(t, slog.New(slog.NewJSONHandler(logs, nil)), hooks)
	rig.start()

	all := objs{
		"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
		"f2":      flagsObj(1, "z"),
		setsName:  withSegmentSources(t),
		segObject: segObj("not: [valid"),
	}

	gen := uint64(0)
	round := func(doc string) {
		gen++

		rig.feed(content(gen, all.with(objs{segObject: segObj(doc)})))
	}

	for range 5 {
		round("not: [valid")
	}

	assert.Equal(t, 1, logs.count(rejectedMsg), "five rounds, one version")

	round("also: [invalid")
	round("also: [invalid")
	assert.Equal(t, 2, logs.count(rejectedMsg), "another content")

	refuse.Store(false)
	round(segHeader + "  - name: beta\n    members: [alice]\n")
	assert.Equal(t, 2, logs.count(rejectedMsg), "an accepted object tells nothing")

	refuse.Store(true)
	round("not: [valid")
	round("not: [valid")
	assert.Equal(t, 3, logs.count(rejectedMsg), "a rejection that returns is told")
}

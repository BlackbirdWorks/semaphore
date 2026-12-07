package keysynctest

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// Log is a log that tests read: the text of each record, one line each.
type Log struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// Write implements [io.Writer].
func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, err := l.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("log: %w", err)
	}

	return n, nil
}

// Count is how many times text is in the log.
func (l *Log) Count(text string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return strings.Count(l.buf.String(), text)
}

// Text is the whole log.
func (l *Log) Text() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

// Logged is a context whose logger writes to the returned log.
func Logged(t *testing.T) (context.Context, *Log) {
	t.Helper()

	out := &Log{}

	return logctx.With(t.Context(), slogkit.NewTextLogger(out, slog.LevelInfo)), out
}

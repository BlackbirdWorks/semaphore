// Package redislog routes the internal log of go-redis into the logger of the relay.
package redislog

import (
	"context"
	"log/slog"
	"unicode"

	"github.com/redis/go-redis/v9"
)

// Logger is the logger that go-redis writes its own messages to (it is set with redis.SetLogger, once, by the
// process). A message of go-redis can quote the address of the
// server ("dial tcp 10.0.0.5:6379: ..."), so only its fixed text (the format, without the arguments) is logged, at
// debug level.
type Logger struct{ log *slog.Logger }

// New is the logger of go-redis that writes to log.
func New(log *slog.Logger) Logger { return Logger{log: log} }

// withheld is logged for a message whose format holds no words: go-redis has call sites that pass "%s" with the whole
// message as the argument, and the arguments are dropped.
const withheld = "go-redis: message withheld"

// Install makes l the logger of go-redis. It sets the one global of go-redis, so only the process calls it.
func Install(l Logger) { redis.SetLogger(l) }

// Printf logs the format of the message; the arguments, which hold the addresses, are dropped. A format that is only
// verbs and separators says nothing without its arguments, so a fixed text is logged instead.
func (l Logger) Printf(ctx context.Context, format string, _ ...any) {
	text := format
	if !hasWords(format) {
		text = withheld
	}

	l.log.LogAttrs(ctx, slog.LevelDebug, "redis client library message", slog.String("message", text))
}

// hasWords tells whether the format holds a letter outside its verbs.
func hasWords(format string) bool {
	inVerb := false

	for _, r := range format {
		switch {
		case inVerb && r == '%':
			inVerb = false // an escaped percent sign
		case inVerb && unicode.IsLetter(r):
			inVerb = false // the verb
		case inVerb:
			// flags, width, precision and argument index
		case r == '%':
			inVerb = true
		case unicode.IsLetter(r):
			return true
		}
	}

	return false
}

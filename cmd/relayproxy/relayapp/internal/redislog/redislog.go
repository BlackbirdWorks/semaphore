// Package redislog routes the internal log of go-redis into the logger of the relay.
package redislog

import (
	"context"
	"log/slog"
)

// Logger is the logger that go-redis writes its own messages to (it is set with redis.SetLogger, once, by the
// process). A message of go-redis can quote the address of the
// server ("dial tcp 10.0.0.5:6379: ..."), so only its fixed text (the format, without the arguments) is logged, at
// debug level.
type Logger struct{ log *slog.Logger }

// New is the logger of go-redis that writes to log.
func New(log *slog.Logger) Logger { return Logger{log: log} }

// Printf logs the format of the message; the arguments, which hold the addresses, are dropped.
func (l Logger) Printf(ctx context.Context, format string, _ ...any) {
	l.log.LogAttrs(ctx, slog.LevelDebug, "redis client library message", slog.String("message", format))
}

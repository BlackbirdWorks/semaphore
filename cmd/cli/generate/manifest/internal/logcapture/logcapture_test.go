package logcapture_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/cli/generate/manifest/internal/logcapture"
)

func TestHandler(t *testing.T) {
	t.Parallel()

	tests := []struct {
		log  func(logger *slog.Logger)
		name string
		want []logcapture.Record
	}{
		{
			name: "a warning with an attribute",
			log:  func(logger *slog.Logger) { logger.Warn("flag ignored", slog.String("flag", "f")) },
			want: []logcapture.Record{{Level: slog.LevelWarn, Message: "flag ignored flag=f"}},
		},
		{
			name: "an error without attributes",
			log:  func(logger *slog.Logger) { logger.Error("broken") },
			want: []logcapture.Record{{Level: slog.LevelError, Message: "broken"}},
		},
		{
			name: "info and debug are not captured",
			log: func(logger *slog.Logger) {
				logger.Info("info")
				logger.Debug("debug")
			},
		},
		{
			name: "records come in the order they were logged",
			log: func(logger *slog.Logger) {
				logger.Warn("first")
				logger.Error("second")
			},
			want: []logcapture.Record{
				{Level: slog.LevelWarn, Message: "first"}, {Level: slog.LevelError, Message: "second"},
			},
		},
		{
			name: "a logger with attributes still captures, the attributes come after the message",
			log: func(logger *slog.Logger) {
				logger.With(slog.String("flag", "f")).Warn("ignored", slog.String("why", "no default"))
			},
			want: []logcapture.Record{{Level: slog.LevelWarn, Message: "ignored flag=f why=no default"}},
		},
		{
			name: "a logger with a group still captures, the keys after it are dotted",
			log: func(logger *slog.Logger) {
				logger.WithGroup("g").With(slog.Int("a", 1)).Warn("grouped", slog.Int("b", 2))
			},
			want: []logcapture.Record{{Level: slog.LevelWarn, Message: "grouped g.a=1 g.b=2"}},
		},
		{
			name: "an empty group name changes nothing",
			log:  func(logger *slog.Logger) { logger.WithGroup("").Warn("plain", slog.String("k", "v")) },
			want: []logcapture.Record{{Level: slog.LevelWarn, Message: "plain k=v"}},
		},
		{
			name: "a derived logger does not change the one it came from",
			log: func(logger *slog.Logger) {
				_ = logger.With(slog.String("x", "y"))

				logger.Warn("original")
			},
			want: []logcapture.Record{{Level: slog.LevelWarn, Message: "original"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got []logcapture.Record

			tt.log(slog.New(logcapture.New(&got)))

			assert.Equal(t, tt.want, got)
		})
	}
}

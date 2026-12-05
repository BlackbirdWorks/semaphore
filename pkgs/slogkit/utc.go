package slogkit

import (
	"io"
	"log/slog"
)

// UTCTime is a [slog.HandlerOptions.ReplaceAttr] function that prints the time of a record in UTC: the stock text
// and JSON handlers print it in the zone of the machine, with its offset.
func UTCTime(groups []string, attr slog.Attr) slog.Attr {
	if len(groups) == 0 && attr.Key == slog.TimeKey && attr.Value.Kind() == slog.KindTime {
		return slog.Time(slog.TimeKey, attr.Value.Time().UTC())
	}

	return attr
}

// NewTextLogger returns the logger of a command line tool: the stock text handler on w, at level, with the time of a
// record in UTC ([UTCTime]). Every command builds its logger here, so that no one forgets the time attribute (an
// architecture test refuses the stock handlers elsewhere).
func NewTextLogger(w io.Writer, level slog.Leveler) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level, ReplaceAttr: UTCTime}))
}

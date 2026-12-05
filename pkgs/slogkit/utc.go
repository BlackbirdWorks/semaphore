package slogkit

import "log/slog"

// UTCTime is a [slog.HandlerOptions.ReplaceAttr] function that prints the time of a record in UTC: the stock text
// and JSON handlers print it in the zone of the machine, with its offset.
func UTCTime(groups []string, attr slog.Attr) slog.Attr {
	if len(groups) == 0 && attr.Key == slog.TimeKey && attr.Value.Kind() == slog.KindTime {
		return slog.Time(slog.TimeKey, attr.Value.Time().UTC())
	}

	return attr
}

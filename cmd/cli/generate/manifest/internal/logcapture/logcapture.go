// Package logcapture is the slog handler that the manifest generator gives to the library it calls: it keeps the
// warnings and errors, in order, to replay them into the output of the command.
package logcapture

import (
	"context"
	"log/slog"
)

// Record is one captured record: the level, and the message with the attributes after it as " key=value".
type Record struct {
	Message string
	Level   slog.Level
}

// Handler records the warnings and the errors that it is given.
type Handler struct {
	records *[]Record
	// attrs is the text of the attributes added with WithAttrs, each as " key=value".
	attrs string
	// group is the prefix of the keys of the groups opened with WithGroup, "name." for each.
	group string
}

// New returns a handler that appends its records to records. It is for one goroutine.
func New(records *[]Record) *Handler { return &Handler{records: records} }

// Enabled reports whether the level is one the generator reports: warnings and errors.
func (*Handler) Enabled(_ context.Context, level slog.Level) bool { return level >= slog.LevelWarn }

// Handle appends the record.
//
//nolint:gocritic // hugeParam: signature fixed by log/slog.Handler
func (h *Handler) Handle(_ context.Context, r slog.Record) error {
	message := r.Message + h.attrs
	r.Attrs(func(a slog.Attr) bool {
		message += " " + h.group + a.Key + "=" + a.Value.String()

		return true
	})

	*h.records = append(*h.records, Record{Level: r.Level, Message: message})

	return nil
}

// WithAttrs returns a handler that adds the attributes after the message of each record.
func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	derived := *h

	for _, a := range attrs {
		derived.attrs += " " + h.group + a.Key + "=" + a.Value.String()
	}

	return &derived
}

// WithGroup returns a handler that puts the name before the keys of the attributes that come after it.
func (h *Handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}

	derived := *h
	derived.group += name + "."

	return &derived
}

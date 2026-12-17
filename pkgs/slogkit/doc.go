// Package slogkit builds a logger: a [slog.Logger] writing JSON or logfmt lines to a writer
// (stderr by default), with the level and the format of the configuration.
//
// The handler is custom, not [slog.JSONHandler] or [slog.TextHandler], because the output is a contract that those
// two cannot give, not even with ReplaceAttr (the log lines are read by tools written for the former zap logger):
//   - the order of the fields is fixed: level, ts, caller, msg in JSON; ts, level, caller, msg in logfmt;
//   - ts is a float of seconds since the epoch, a duration a float of seconds, a level is debug, info, warn, error or
//     fatal;
//   - caller is "dir/file.go:line" (the last two path elements), resolved once for each program counter;
//   - a group is a flat dotted key (outer.inner), in JSON too;
//   - an error and a URL value, also one inside a logged struct, show scheme, host and path only: no secret of a
//     URL reaches the log;
//   - the trace_id and span_id of the span in the context are added, unless the record or the logger has a trace_id;
//   - the format and the level change at run time ([Logger.Update]) for every logger derived from the first;
//   - a record of the usual attribute kinds is written without an allocation, from a pooled buffer.
package slogkit

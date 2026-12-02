// Package boundedio reads a stream into memory within a limit. It is the one place that reads a body, a file or an
// object whose size the caller does not trust: [Read] for any reader, [ReadBody] and [LimitBody] for the body of an
// HTTP request. A stream with more than the limit is refused with [ErrTooLarge], carried by a [LimitError] that names
// the limit and never the content.
package boundedio

package segments

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

const (
	// NormalizeNone leaves the id as it is. It is the default.
	NormalizeNone Normalization = "none"
	// NormalizeTrimLower trims the white space around the id and lowers it.
	NormalizeTrimLower Normalization = "trimLower"
)

const (
	// ReasonEmpty is a line with no id.
	ReasonEmpty Reason = "empty"
	// ReasonTooLong is a line or an id over the limit.
	ReasonTooLong Reason = "tooLong"
	// ReasonInvalid is an id that is not valid for the segment.
	ReasonInvalid Reason = "invalid"
	// ReasonColumn is a CSV record with no such column.
	ReasonColumn Reason = "column"
)

// lineBreakRoom is the room that the scanner needs after a line for its break (CR LF).
const lineBreakRoom = 2

// DefaultMaxLine is the longest line, in bytes, that [Lines] reads when it is given no bound: 64 KiB.
const DefaultMaxLine = 64 * 1024

// errYieldedEOF is the error of an input that yields an error that matches [io.EOF].
var errYieldedEOF = errors.New("segments: the input yielded an end-of-file error")

// ErrLineTooLong is yielded by [Lines] for a line over its bound; the input ends there.
var ErrLineTooLong = errors.New("segments: a line of the input is longer than the bound")

// Normalization is how ids are normalised before they are written and looked up: the same as the resolver of the
// relay.
type Normalization string

// Reason is why a line of an input was not taken as an id.
type Reason string

// Rejections counts the lines of an input that were not an id, by reason.
type Rejections struct {
	// Empty counts the lines with no id.
	Empty int64
	// TooLong counts the lines or ids over the limit.
	TooLong int64
	// Invalid counts the ids that are not valid UTF-8 under a normalising segment, or have a control character.
	Invalid int64
	// Column counts the CSV records with no such column.
	Column int64
}

// rejection is the error that [Reject] makes.
type rejection struct{ reason Reason }

// seqSource gives an input of ids ([iter.Seq2]) as the pull source that the engine reads.
type seqSource struct {
	next func() (string, error, bool)
	stop func()
	line int
}

// String is the name of the normalization, as the relay configuration spells it.
func (n Normalization) String() string { return string(n) }

func (n Normalization) effective() Normalization {
	if n == "" {
		return NormalizeNone
	}

	return n
}

func (r *Rejections) add(reason segmentadmin.Reason) {
	switch reason {
	case segmentadmin.ReasonEmpty:
		r.Empty++
	case segmentadmin.ReasonTooLong:
		r.TooLong++
	case segmentadmin.ReasonInvalid:
		r.Invalid++
	case segmentadmin.ReasonColumn:
		r.Column++
	}
}

func (r *rejection) Error() string { return "segments: the line is not an id: " + string(r.reason) }

// Reject is the value to yield, in place of an id, for a line of an input that holds no id (a blank line, a line that
// is too long): the call counts it in [Report.Rejected] and goes on. Any other error that an input yields ends the
// call.
func Reject(reason Reason) error { return &rejection{reason: reason} }

func newSeqSource(seq iter.Seq2[string, error]) *seqSource {
	next, stop := iter.Pull2(seq)

	return &seqSource{next: next, stop: stop}
}

// Next implements [segmentadmin.Source].
func (s *seqSource) Next() (segmentadmin.Record, error) {
	id, err, ok := s.next()
	if !ok {
		return segmentadmin.Record{}, io.EOF
	}

	s.line++

	rej, isRej := errors.AsType[*rejection](err)
	if isRej {
		return segmentadmin.Record{Reason: segmentadmin.Reason(rej.reason), Line: s.line}, nil
	}

	if err != nil {
		if errors.Is(err, io.EOF) {
			// The end of the input is the end of the iterator, never an error value: an error that matches io.EOF
			// would be read as the end and the call would remove the members that the input did not reach.
			return segmentadmin.Record{}, fmt.Errorf("%w: %s", errYieldedEOF, err.Error())
		}

		return segmentadmin.Record{}, err
	}

	return segmentadmin.Record{ID: id, Line: s.line}, nil
}

// resolver is the name of the normalization in the resolver of the relay.
func (n Normalization) resolver() resolver.Normalization { return resolver.Normalization(n) }

// Lines turns a reader of ids, one on each line, into an input for [Writer.CheckStream], [Writer.AddStream],
// [Writer.RemoveStream], [Writer.AddFrom] and [Writer.RemoveFrom] without holding more than one line: it trims the
// white space around each line (a CRLF ends a line too) and skips the blank ones. A line longer than maxLine bytes
// (zero or less means [DefaultMaxLine]) ends the input with [ErrLineTooLong]; so does an error of the reader, with its
// own text.
func Lines(reader io.Reader, maxLine int) iter.Seq2[string, error] {
	if maxLine <= 0 {
		maxLine = DefaultMaxLine
	}

	return func(yield func(string, error) bool) {
		scan := bufio.NewScanner(reader)
		// the scanner needs room for the line break after a line of maxLine bytes (CR LF is two): the bound itself is
		// checked on the line
		scan.Buffer(make([]byte, 0, min(maxLine, bufio.MaxScanTokenSize)), maxLine+lineBreakRoom)

		for scan.Scan() {
			if len(scan.Bytes()) > maxLine {
				yield("", ErrLineTooLong)

				return
			}

			line := strings.TrimSpace(scan.Text())
			if line == "" {
				continue
			}

			if !yield(line, nil) {
				return
			}
		}

		err := scan.Err()
		if errors.Is(err, bufio.ErrTooLong) {
			err = ErrLineTooLong
		}

		if err != nil {
			yield("", fmt.Errorf("read the input: %w", err))
		}
	}
}

package redisproto

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
)

// ScanCount is the COUNT hint of each SSCAN page of a snapshot read.
const ScanCount = 1000

// MaxScanPages is the most pages that one scan may take: a store that keeps answering pages (a cursor loop) fails the
// scan instead of running for ever. At a COUNT of 1000 it is a set of more than a billion members.
const MaxScanPages = 1 << 20

// ScanReplyLen is the length of the reply of SSCAN: the cursor and the list.
const ScanReplyLen = 2

// VersionPrefix is put before a value that was read from a version key, so that no stored value can be equal to
// [segment.AbsentVersion], the token of a version key that does not exist.
const VersionPrefix = "v:"

// The reasons that a page of a scan is refused. The providers wrap them in their ErrProtocol.
var (
	ErrScanShape    = errors.New("a scan reply is not a cursor and a list of strings")
	ErrScanCursor   = errors.New("the cursor of a scan reply is not a number")
	ErrCursorLoop   = errors.New("the scan returned the cursor that it was sent")
	ErrTooManyPages = errors.New("the scan took more pages than the limit")
)

// IsTransportErr tells whether err is the end of the connection or of the context, or a failure to get one: EOF, a
// reset, a closed or timed out socket, a dial error, a cancelled or expired context. The sentinels of the client
// library that mean the same (a closed client, a pool that is exhausted) are the extra values, which a provider
// passes: a parse error or any other protocol error is not a transport error.
func IsTransportErr(err error, extra ...error) bool {
	for _, sentinel := range [...]error{
		io.EOF, io.ErrUnexpectedEOF, net.ErrClosed, context.Canceled, context.DeadlineExceeded,
		syscall.ECONNRESET, syscall.EPIPE,
	} {
		if errors.Is(err, sentinel) {
			return true
		}
	}

	for _, sentinel := range extra {
		if errors.Is(err, sentinel) {
			return true
		}
	}

	_, ok := errors.AsType[net.Error](err)

	return ok
}

// IsWrongTypeReply reports whether the text of an error reply of the store says that the key holds another kind of
// value: an error about one set, not of the store (a loading store or a cluster that is down answers other errors).
func IsWrongTypeReply(text string) bool {
	return strings.HasPrefix(text, "WRONGTYPE")
}

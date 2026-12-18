package connectcheck

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/blackbirdworks/semaphore/pkgs/tlsroots"
)

// Class is the closed set of failure classes an operator can act on.
type Class string

// The classes.
const (
	// ClassRefused is a host that answered that nothing listens on the port.
	ClassRefused Class = "refused"
	// ClassTimeout is a check that did not end within its bound (a black-holed address, a stalled server).
	ClassTimeout Class = "timeout"
	// ClassDNS is a name that did not resolve.
	ClassDNS Class = "dns"
	// ClassTLS is a failed TLS handshake or an unverified certificate.
	ClassTLS Class = "tls"
	// ClassAuth is a refused login: a wrong password, missing credentials, an invalid signature, access denied.
	ClassAuth Class = "auth"
	// ClassNotFound is a bucket, table or database that does not exist.
	ClassNotFound Class = "not_found"
	// ClassPermission is a command or an action that the ACL or the policy of the identity forbids.
	ClassPermission Class = "permission"
	// ClassOther is any other failure.
	ClassOther Class = "other"
)

// Cause is the fixed phrase of a class: what the class means, never the text of a client.
func Cause(class Class) string {
	switch class {
	case ClassRefused:
		return "nothing listens at the address: check the host, the port and the firewall"
	case ClassTimeout:
		return "no answer within the bound: check the route to the address, the firewall and the connect timeout"
	case ClassDNS:
		return "the name does not resolve: check the host name and the DNS of the relay"
	case ClassTLS:
		return "the TLS handshake failed: check tls.enable, the CA bundle and the server name"
	case ClassAuth:
		return "the credentials were refused: check the user, the password or the key"
	case ClassNotFound:
		return "the bucket, table or database does not exist: check its name and the region"
	case ClassPermission:
		return "the identity may not run the check: check the ACL or the policy"
	case ClassOther:
		return "the check failed"
	}

	return "the check failed"
}

// Error is a failure with its class. Its text is the class: it never holds a secret.
type Error struct {
	wrapped error
	class   Class
	detail  string
}

// Error implements error.
func (e *Error) Error() string { return string(e.class) }

// Unwrap returns the error that the class was read from, when it is safe to keep (a sentinel); nil otherwise.
func (e *Error) Unwrap() error { return e.wrapped }

// Fail returns the failure of class.
func Fail(class Class) *Error { return &Error{class: class} }

// FailBecause returns the failure of class that raw caused. Only a description of raw is kept (see [Describe]): its
// text never is.
func FailBecause(class Class, raw error) *Error { return &Error{class: class, detail: Describe(raw)} }

// namedReplyCode tells whether word is one of the code words of the error replies of a Redis-compatible server that may
// be named: a fixed list, so that the first word of any other text is never shown.
func namedReplyCode(word string) bool {
	switch word {
	case "ERR", "MOVED", "ASK", "LOADING", "BUSY", "READONLY", "MASTERDOWN", "CLUSTERDOWN", "TRYAGAIN", "NOSCRIPT",
		"WRONGTYPE", "EXECABORT", "OOM", "NOREPLICAS", "CROSSSLOT", "NOPERM", "WRONGPASS", "NOAUTH", "NOTBUSY",
		"UNBLOCKED":
		return true
	}

	return false
}

// Describe says what kind of error raw is without showing its text: the code word of a server reply when it is one of a
// fixed list ("reply ERR"), else the Go type of the innermost error ("error type" and the type name).
func Describe(raw error) string {
	if raw == nil {
		return ""
	}

	if word := replyWord(raw); namedReplyCode(word) {
		return "reply " + word
	}

	if fixed, ok := errors.AsType[*fixedTextError](raw); ok {
		return "error " + strconv.Quote(fixed.text)
	}

	root := raw

	for {
		next := errors.Unwrap(root)
		if next == nil {
			break
		}

		root = next
	}

	return fmt.Sprintf("error type %T", root)
}

// causelessText is the text that stands for an error whose own text can not be read.
const causelessText = "an error without a cause"

// text is the text of err, [causelessText] when err holds a [net.OpError] without a cause anywhere in its tree: the
// Error method of such an error dereferences its nil cause, and so does the one of every error that holds it. Every
// text of a foreign error that this package reads comes through here.
func text(err error) string {
	if causeless(err) {
		return causelessText
	}

	return err.Error()
}

// replyWord is the first word of the text of raw, "" when the text is not safe to read (see [text]): such an error
// says what it is by its type ([Describe]).
func replyWord(raw error) string {
	if causeless(raw) {
		return ""
	}

	word, _, _ := strings.Cut(raw.Error(), " ")

	return word
}

// causeless tells whether any error of the tree of err (every branch of [errors.Join] and of a multi-wrap, every cause)
// is a [net.OpError] without a cause: the one error of the standard library whose text can not be read.
func causeless(err error) bool {
	return anyNode(err, func(node error) bool {
		opErr, ok := opErrorOf(node)

		return ok && (opErr == nil || opErr.Err == nil)
	})
}

// anyNode tells whether match is true for any error of the tree of err, err included.
func anyNode(err error, match func(error) bool) bool {
	if err == nil {
		return false
	}

	if match(err) {
		return true
	}

	if branches, ok := branchesOf(err); ok {
		return slices.ContainsFunc(branches, func(branch error) bool { return anyNode(branch, match) })
	}

	return anyNode(errors.Unwrap(err), match)
}

// opErrorOf is err as a [net.OpError], when it is one itself: the walk of a tree looks at each error, where
// [errors.As] goes down the chain.
func opErrorOf(err any) (*net.OpError, bool) {
	opErr, ok := err.(*net.OpError)

	return opErr, ok
}

// branchesOf are the errors that err wraps, when it wraps many (Unwrap() []error).
func branchesOf(err any) ([]error, bool) {
	multi, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return nil, false
	}

	return multi.Unwrap(), true
}

// fixedTextError is a failure of a client whose text is fixed: a sentinel of the library, never an address or a secret.
type fixedTextError struct {
	err  error
	text string
}

func (f *fixedTextError) Error() string { return text(f.err) }
func (f *fixedTextError) Unwrap() error { return f.err }

// Fixed marks err as a sentinel of a client whose text is fixed: [Describe] then tells its text, not only its Go type.
// The caller names only errors that hold no address and no secret.
func Fixed(err error) error { return &fixedTextError{err: err, text: text(err)} }

// Detail is the description that the failure carries ([Describe]), empty when it has none.
func Detail(err error) string {
	if carrier, ok := errors.AsType[*tagged](err); ok {
		return carrier.detail
	}

	if own, ok := errors.AsType[*Error](err); ok {
		return own.detail
	}

	return Describe(err)
}

// Tag returns sentinel with the class of raw attached: [errors.Is] still matches sentinel and its text is unchanged, so
// the adapters keep their sanitised errors and the check can still tell refused from dns from tls. raw is read, never
// kept.
func Tag(sentinel, raw error) error {
	return &tagged{sentinel: sentinel, class: Classify(raw), detail: Describe(raw)}
}

type tagged struct {
	sentinel error
	detail   string
	class    Class
}

func (t *tagged) Error() string { return text(t.sentinel) }
func (t *tagged) Unwrap() error { return t.sentinel }

// Wrap returns err with class attached: [errors.Is] still matches what err wraps and its text is unchanged, so a caller
// that knows the class (the first dial of a store failed as refused) keeps it for [ClassOf].
func Wrap(err error, class Class) error {
	return &tagged{sentinel: err, class: class, detail: Describe(err)}
}

// ClassOf is the class of err: the one an adapter attached, else the one of the typed errors of the standard library.
func ClassOf(err error) Class {
	if carrier, ok := errors.AsType[*tagged](err); ok {
		return carrier.class
	}

	if own, ok := errors.AsType[*Error](err); ok {
		return own.class
	}

	return Classify(err)
}

// Classify reads the typed errors of the standard library: a name that did not resolve, a refused connection, a TLS
// failure and a timeout. It never reads the text of an error.
func Classify(err error) Class {
	switch {
	case isAs[*net.DNSError](err):
		return ClassDNS
	case tlsroots.IsCertError(err), isAs[tls.RecordHeaderError](err), isAs[tls.AlertError](err), isPeerAlert(err):
		return ClassTLS
	case errors.Is(err, syscall.ECONNREFUSED), isWindowsRefused(err):
		return ClassRefused
	case errors.Is(err, context.DeadlineExceeded), isNetTimeout(err):
		return ClassTimeout
	}

	return ClassOther
}

// isNetTimeout reports whether err, or an error that it wraps, is a [net.Error] that timed out.
func isNetTimeout(err error) bool {
	netErr, ok := errors.AsType[net.Error](err)

	return ok && netErr.Timeout()
}

// isAs reports whether err, or an error that it wraps, is an E.
func isAs[E error](err error) bool {
	_, ok := errors.AsType[E](err)

	return ok
}

// String implements [fmt.Stringer].
func (c Class) String() string { return string(c) }

var _ fmt.Stringer = Class("")

// OfReplyCode is the class of the code word of an error reply of a Redis-compatible server (the first word of the
// reply, see the replycode package): a refused login is [ClassAuth], a command that the ACL forbids is
// [ClassPermission], any other code [ClassOther].
func OfReplyCode(code string) Class {
	switch code {
	case "NOPERM":
		return ClassPermission
	case "WRONGPASS", "NOAUTH":
		return ClassAuth
	}

	return ClassOther
}

// isWindowsRefused tells WSAECONNREFUSED (10061), the code of a refused connection on Windows, where
// [syscall.ECONNREFUSED] is another number.
func isWindowsRefused(err error) bool {
	const wsaRefused syscall.Errno = 10061

	errno, ok := errors.AsType[syscall.Errno](err)

	return ok && errno == wsaRefused
}

// isPeerAlert tells a fatal TLS alert that the peer sent: Go keeps its type private ("remote error: tls: ..."), and a
// TCP dial shows it inside a [net.OpError] and not as a [tls.AlertError] (which is the type of QUIC alerts).
func isPeerAlert(err error) bool {
	return anyNode(err, func(node error) bool {
		opErr, ok := opErrorOf(node)

		// an OpError may carry no cause, and its cause may hold one
		return ok && opErr != nil && opErr.Err != nil && !causeless(opErr.Err) &&
			strings.HasPrefix(opErr.Err.Error(), "remote error: tls:")
	})
}

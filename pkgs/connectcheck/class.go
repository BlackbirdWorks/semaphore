package connectcheck

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strings"
	"syscall"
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

// causes are the fixed phrases of the log line: what the class means, never the text of a client.
var causes = map[Class]string{
	ClassRefused:    "nothing listens at the address: check the host, the port and the firewall",
	ClassTimeout:    "no answer within the bound: check the route to the address, the firewall and the connect timeout",
	ClassDNS:        "the name does not resolve: check the host name and the DNS of the relay",
	ClassTLS:        "the TLS handshake failed: check tls.enable, the CA bundle and the server name",
	ClassAuth:       "the credentials were refused: check the user, the password or the key",
	ClassNotFound:   "the bucket, table or database does not exist: check its name and the region",
	ClassPermission: "the identity may not run the check: check the ACL or the policy",
	ClassOther:      "the check failed",
}

// Cause is the fixed phrase of a class.
func Cause(class Class) string {
	if text, ok := causes[class]; ok {
		return text
	}

	return causes[ClassOther]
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
func Fail(class Class) error { return &Error{class: class} }

// FailBecause returns the failure of class that raw caused. Only a description of raw is kept (see [Describe]): its
// text never is.
func FailBecause(class Class, raw error) error { return &Error{class: class, detail: Describe(raw)} }

// replyCodes are the code words of the error replies of a Redis-compatible server that may be named: a fixed list, so
// that the first word of any other text is never shown.
var replyCodes = map[string]struct{}{
	"ERR": {}, "MOVED": {}, "ASK": {}, "LOADING": {}, "BUSY": {}, "READONLY": {}, "MASTERDOWN": {}, "CLUSTERDOWN": {},
	"TRYAGAIN": {}, "NOSCRIPT": {}, "WRONGTYPE": {}, "EXECABORT": {}, "OOM": {}, "NOREPLICAS": {}, "CROSSSLOT": {},
	"NOPERM": {}, "WRONGPASS": {}, "NOAUTH": {}, "NOTBUSY": {}, "UNBLOCKED": {},
}

// Describe says what kind of error raw is without showing its text: the code word of a server reply when it is one of a
// fixed list ("reply ERR"), else the Go type of the innermost error ("error type *net.OpError").
func Describe(raw error) string {
	if raw == nil {
		return ""
	}

	word, _, _ := strings.Cut(raw.Error(), " ")
	if _, ok := replyCodes[word]; ok {
		return "reply " + word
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

// Tag returns sentinel with the class of raw attached: errors.Is still matches sentinel and its text is unchanged, so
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

func (t *tagged) Error() string { return t.sentinel.Error() }
func (t *tagged) Unwrap() error { return t.sentinel }

// Wrap returns err with class attached: errors.Is still matches what err wraps and its text is unchanged, so a caller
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
	var (
		dns     *net.DNSError
		verify  *tls.CertificateVerificationError
		unknown x509.UnknownAuthorityError
		host    x509.HostnameError
		invalid x509.CertificateInvalidError
		record  tls.RecordHeaderError
		alert   tls.AlertError
		netErr  net.Error
	)

	switch {
	case errors.As(err, &dns):
		return ClassDNS
	case errors.As(err, &verify), errors.As(err, &unknown), errors.As(err, &host), errors.As(err, &invalid),
		errors.As(err, &record), errors.As(err, &alert):
		return ClassTLS
	case errors.Is(err, syscall.ECONNREFUSED):
		return ClassRefused
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return ClassTimeout
	}

	return ClassOther
}

// String implements fmt.Stringer.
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

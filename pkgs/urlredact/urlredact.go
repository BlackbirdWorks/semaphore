package urlredact

import (
	"errors"
	"net/url"
	"regexp"
	"strings"
)

var (
	errInvalidURL              = errors.New("invalid URL")
	errInvalidLocationHeaderIn = errors.New("invalid Location header in the redirect response")
)

// RedactedURL replaces a URL that must not be shown at all (one that can not be parsed, so its content is unknown).
const RedactedURL = "[REDACTED]"

// trailingPunctuation ends a URL that sits in a sentence: it is not part of the URL.
const trailingPunctuation = ".,;:!)]}>"

var embeddedURL = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.\-]*://[^\s"']*`)

// The rule of this package: a URL in a log, an error or a status shows its scheme, host and path, never the user info,
// the query or the fragment ([WithoutSecrets], [RedactURL], [RedactURLError]). A kind whose PATH is the secret (a
// Slack, Discord or Microsoft Teams webhook, a generic webhook) shows scheme and host only ([SecretPath],
// [RedactSecretPathError]). A secret in the path of any other kind is shown: do not put one there.

// RedactURLError reduces every URL in the text of err by the rule of the package (scheme, host and path stay): the URL
// of a [*url.Error] and the URLs that a plain text error quotes (a wrapped chain, a cause that quotes a redirect
// target). The operation and the root cause are kept so the error stays actionable, and the chain stays: [errors.Is]
// and [errors.As] still reach what err wraps. An error with no URL in it is returned as it is.
//
// A URL that can not be parsed is replaced entirely ([RedactedURL]), and the cause of a parse error is dropped, because
// it quotes the unparsable input. The error that is returned prints the reduced text with every verb, but the original
// error stays reachable through [errors.Unwrap]: do not print what it unwraps to.
func RedactURLError(err error) error {
	return redactError(err, false)
}

// RedactSecretPathError is [RedactURLError] for a kind whose URL path is the secret: only the scheme and the host of
// each URL stay.
func RedactSecretPathError(err error) error {
	return redactError(err, true)
}

func redactError(err error, hostOnly bool) error {
	if err == nil {
		return nil
	}

	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		redacted := redactURLError(urlErr, hostOnly)

		msg := err.Error()
		if msg == urlErr.Error() {
			// the error is the *url.Error itself: its type, with Timeout and Temporary, stays
			return redacted
		}

		shown := strings.ReplaceAll(msg, urlErr.Error(), redacted.Error())

		return &textError{text: reduceText(shown, hostOnly), err: err}
	}

	if msg := err.Error(); strings.Contains(msg, "://") {
		if reduced := reduceText(msg, hostOnly); reduced != msg {
			return &textError{text: reduced, err: err}
		}
	}

	return err
}

func redactURLError(urlErr *url.Error, hostOnly bool) error {
	if urlErr.Op == "parse" {
		// The causes of url.Parse quote a part of the raw input (for example `invalid port ":secret" after
		// host` when the password of "https://user:secret" is read as a port), and the input can not be
		// trusted to be free of credentials. The cause is dropped instead of being pattern matched.
		return &url.Error{Op: urlErr.Op, URL: RedactedURL, Err: errInvalidURL}
	}

	cause := urlErr.Err

	if cause != nil {
		msg := cause.Error()

		switch {
		case strings.Contains(msg, "Location header"):
			// the redirect target is quoted, possibly without a scheme.
			cause = errInvalidLocationHeaderIn
		case strings.Contains(msg, "://"):
			if reduced := reduceText(msg, hostOnly); reduced != msg {
				cause = &textError{text: reduced, err: cause}
			}
		}
	}

	return &url.Error{Op: urlErr.Op, URL: reduceRaw(urlErr.URL, hostOnly), Err: cause}
}

// RedactURL returns a URL that is safe to put in an error or a log: the scheme, the host and the path are kept, the
// user info, the query string and the fragment are dropped. A value that can not be parsed is replaced entirely,
// because its content is unknown.
func RedactURL(raw string) string {
	return reduceRaw(raw, false)
}

// RedactSecretPathURL is [RedactURL] for a URL whose path is the secret: only the scheme and the host are kept.
func RedactSecretPathURL(raw string) string {
	return reduceRaw(raw, true)
}

func reduceRaw(raw string, hostOnly bool) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return RedactedURL
	}

	return reduceURL(parsed, hostOnly).String()
}

func reduceURL(parsed *url.URL, hostOnly bool) *url.URL {
	clean := WithoutSecrets(parsed)
	if hostOnly {
		clean.Path, clean.RawPath, clean.Opaque = "", "", ""
	}

	return clean
}

// reduceText replaces every URL that text quotes by its reduced form.
func reduceText(text string, hostOnly bool) string {
	return embeddedURL.ReplaceAllStringFunc(text, func(found string) string {
		trimmed := strings.TrimRight(found, trailingPunctuation)

		return reduceRaw(trimmed, hostOnly) + found[len(trimmed):]
	})
}

// textError is an error with the text of the error it wraps reduced. It prints the reduced text with every verb and
// wraps the original, so [errors.Is] and [errors.As] still work.
type textError struct {
	err  error
	text string
}

func (e *textError) Error() string { return e.text }

func (e *textError) GoString() string { return e.text }

func (e *textError) Unwrap() error { return e.err }

// WithoutSecrets returns a copy of u that is safe to record: the user info, the query string and the fragment are
// dropped, the scheme, the host and the path are kept (the rule of the package, and of the client spans). The path of a
// client that carries a token in it must not use it: see [SecretPath].
func WithoutSecrets(u *url.URL) *url.URL {
	if u == nil {
		return nil
	}

	clean := *u
	clean.User = nil
	clean.RawQuery = ""
	clean.ForceQuery = false
	clean.Fragment = ""
	clean.RawFragment = ""

	return &clean
}

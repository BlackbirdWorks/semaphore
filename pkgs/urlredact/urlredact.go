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

// schemeStart finds where a URL of a text starts: a scheme and "://" (the end of a URL is found by [reduceText]).
var schemeStart = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.\-]*://`)

// RedactURLError reduces every URL in the text of err by the rule of the package (scheme, host and path stay): the URL
// of a [*url.Error] and the URLs that a plain text error quotes (a wrapped chain, a cause that quotes a redirect
// target). The operation and the root cause are kept so the error stays actionable, and the chain stays: [errors.Is]
// and [errors.As] still reach what err wraps. An error with no URL in it is returned as it is.
//
// A URL that can not be parsed is replaced entirely ([RedactedURL]), and the cause of a parse error is dropped, because
// it quotes the unparsable input. The error that is returned prints the reduced text with every verb, but the original
// error stays reachable through [errors.Unwrap]: do not print what it unwraps to. That holds for a [*url.Error] that
// another one wraps as well: the original stays in the chain (so that [errors.Is] finds it), and only the text is
// reduced. A parse error is the exception: it is replaced, and not kept.
func RedactURLError(err error) error {
	return redactError(err, false)
}

// ErrorText is the text of err with the URLs in it reduced by the rule of the package: the text to put in a status, a
// problem or an event that an operator reads. A nil error is the empty text.
func ErrorText(err error) string {
	if err == nil {
		return ""
	}

	return RedactURLError(err).Error()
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
		redacted := reduceURLError(urlErr, hostOnly)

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

func reduceURLError(urlErr *url.Error, hostOnly bool) error {
	if urlErr.Op == "parse" {
		// The causes of url.Parse quote a part of the raw input (for example `invalid port ":secret" after
		// host` when the password of "https://user:secret" is read as a port), and the input can not be
		// trusted to be free of credentials. The cause is dropped instead of being pattern matched.
		return &url.Error{Op: urlErr.Op, URL: RedactedURL, Err: errInvalidURL}
	}

	cause := urlErr.Err
	if cause != nil {
		msg := cause.Error()

		nestedErr, nested := errors.AsType[*url.Error](cause)

		switch {
		case nested:
			// a *url.Error in the cause (a proxy URL that does not parse, say) is reduced by the same rule, so
			// a parse error drops what it quotes of the raw input. Any other cause keeps the original in the
			// chain (as every other text does), so that errors.Is still reaches it: its text is the reduced one.
			reduced := redactError(cause, hostOnly)
			if nestedErr.Op == "parse" {
				cause = reduced
			} else {
				cause = &textError{text: reduced.Error(), err: cause}
			}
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

// reduceText replaces every URL that text quotes by its reduced form, in one pass over the text: the starts of the URLs
// are found once, and each URL ends at the first of a space, a double quote, "<", ">" or the start of the next URL.
//
// The start of another URL ends the one before it only when that one has no query and no fragment yet: after a "?" or a
// "#" a scheme belongs to the query or the fragment (a redirect target, say), which are dropped as a whole, with
// whatever URL they hold. In host-only mode the path is dropped as well, so a scheme in it never ends the URL.
//
// So `https://h/a?x=1,https://h2/b?y=2` is one URL whose second half is lost: a loss of fidelity that is accepted, a
// secret that survives is not. A URL that follows a single quote may hold apostrophes (a URL character): a closing
// quote is only the last apostrophe of its span, so that what lies before it is dropped with the URL. When the end is
// ambiguous, more is dropped, never less. The cost is linear in the length of the text, whatever it holds.
func reduceText(text string, hostOnly bool) string {
	starts := schemeStart.FindAllStringIndex(text, -1)
	if len(starts) == 0 {
		return text
	}

	var out strings.Builder

	pos := 0
	next := 0 // the first start that is not before the byte that is read

	for _, loc := range starts {
		start := loc[0]
		if start < pos {
			continue // in the query or the fragment of the URL that was just reduced
		}

		end := endOfURL(text, loc[1], starts, &next, hostOnly)
		if start > 0 && text[start-1] == '\'' {
			end = beforeClosingQuote(text, start, end)
		}

		found := text[start:end]
		trimmed := strings.TrimRight(found, trailingPunctuation)

		_, _ = out.WriteString(text[pos:start])
		_, _ = out.WriteString(reduceRaw(trimmed, hostOnly))
		_, _ = out.WriteString(found[len(trimmed):])

		pos = end
	}

	_, _ = out.WriteString(text[pos:])

	return out.String()
}

// endOfURL is the end of the URL whose body starts at from: the first space, double quote, "<" or ">", or the start of
// the next URL while the URL has no query and no fragment (and never, in host-only mode, where the path is dropped as
// well). next is the index of the first start that is not before the byte that is read; it only moves forward, so the
// text is read once.
func endOfURL(text string, from int, starts [][]int, next *int, hostOnly bool) int {
	// in host-only mode the path is a secret too: a scheme in it belongs to the URL, whose end is its real end
	end, inQuery := from, hostOnly

	for end < len(text) && !isURLEnd(text[end]) {
		for *next < len(starts) && starts[*next][0] < end {
			*next++
		}

		if !inQuery && *next < len(starts) && starts[*next][0] == end {
			break // the next URL starts here
		}

		inQuery = inQuery || text[end] == '?' || text[end] == '#'
		end++
	}

	return end
}

// beforeClosingQuote moves the end of a URL that a single quote opened before the closing quote, the last apostrophe
// of the span (what is before it is dropped with the URL: an apostrophe is a character of a URL, and a secret may
// follow one).
func beforeClosingQuote(text string, start, end int) int {
	span := strings.TrimRight(text[start:end], trailingPunctuation)
	if strings.HasSuffix(span, "'") {
		return start + len(span) - 1
	}

	return end
}

// isURLEnd tells if a byte can not be part of a URL of a text: a space, a double quote, "<" or ">".
func isURLEnd(char byte) bool {
	switch char {
	case ' ', '\t', '\n', '\r', '\f', '"', '<', '>':
		return true
	}

	return false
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
// client that carries a token in it must not use it: see [RedactSecretPathError].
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

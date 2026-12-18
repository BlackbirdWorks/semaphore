package urlredact

import (
	"errors"
	"net/url"
	"regexp"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/errtree"
)

// causelessText is the text that stands for an error whose own text can not be read: it holds a [net.OpError] without a
// cause, whose Error method dereferences the nil cause.
const causelessText = "an error without a cause"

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
// target). The operation and the root cause are kept so the error stays actionable.
//
// The contract, for the error that is returned: its text (with every verb) holds no user info, no secret query value
// and no raw text of a URL that can not be parsed; and neither does the text of any error that [errors.Unwrap] reaches,
// along every branch of a join. A node whose text holds such a URL is replaced by a node with the reduced text (a
// [*url.Error] by a copy with the reduced URL; a URL that can not be parsed is [RedactedURL], and the cause of the
// parse error is dropped, because it quotes the unparsable input). Every other node stays, so [errors.Is] still finds
// sentinels (io.EOF, [context.DeadlineExceeded]) and [errors.As] the typed errors that do not carry such a URL; a
// replacing node has Timeout and Temporary exactly when the node it replaces has them, and answers as it does. A
// replaced node is not reachable: [errors.Is] with the original [*url.Error] that held a URL with a secret is false,
// and neither is [errors.As] for a replaced node or for a typed error above it (only the safe nodes below stay
// reachable, sentinels included). An error with no URL to reduce is returned as it is, and so is an error whose text
// can not be read ([net.OpError] without a cause).
func RedactURLError(err error) error {
	return redactError(err, false)
}

// ErrorText is the text of err with the URLs in it reduced by the rule of the package: the text to put in a status, a
// problem or an event that an operator reads. A nil error is the empty text.
func ErrorText(err error) string {
	if err == nil {
		return ""
	}

	cleaned := RedactURLError(err)
	if errtree.Causeless(cleaned) {
		return causelessText
	}

	return cleaned.Error()
}

// RedactSecretPathError is [RedactURLError] for a kind whose URL path is the secret: only the scheme and the host of
// each URL stay.
func RedactSecretPathError(err error) error {
	return redactError(err, true)
}

func redactError(err error, hostOnly bool) error {
	if !mayHoldURL(err) {
		return err
	}

	_, cleaned := clean(err, hostOnly)

	return cleaned
}

// mayHoldURL is the first check, as cheap as it can be: an error has nothing to reduce when no node of its tree is a
// [*url.Error] and no node whose text can be read quotes a URL. Every node is asked, not only the top one: a wrapper
// may show a text of its own and hide a cause that quotes a URL. The text of a node that can not be read is not read.
func mayHoldURL(err error) bool {
	if err == nil {
		return false
	}

	if _, ok := errors.AsType[*url.Error](err); ok {
		return true
	}

	return errtree.Any(err, func(node error) bool {
		return !errtree.Causeless(node) && strings.Contains(node.Error(), "://")
	})
}

// clean returns err with the whole tree of it made safe, and whether it replaced anything. A node that holds no URL to
// reduce stays as it is, with the nodes under it; a node whose text holds one is replaced by a node with the reduced
// text that keeps the safe nodes under it. A [*url.Error] is replaced by a copy with the reduced URL and a safe cause.
func clean(err error, hostOnly bool) (bool, error) {
	if err == nil {
		return false, nil
	}

	if urlErr, ok := urlErrorOf(err); ok {
		return cleanURLError(urlErr, hostOnly)
	}

	kids, multi := children(err)
	cleaned := make([]error, len(kids))
	changed := make([]bool, len(kids))
	anyChanged := false

	for i, kid := range kids {
		changed[i], cleaned[i] = clean(kid, hostOnly)
		anyChanged = anyChanged || changed[i]
	}

	if errtree.Causeless(err) {
		// the text of err can not be read: it stays as it is, unless a node under it was replaced, and then it is
		// replaced as well, with a text that shows nothing of the tree
		if !anyChanged {
			return false, err
		}

		return true, newTextError(err, causelessText, cleaned, multi)
	}

	msg := err.Error()
	shown := msg

	for i, kid := range kids {
		if changed[i] {
			shown = strings.ReplaceAll(shown, kid.Error(), cleaned[i].Error())
		}
	}

	if strings.Contains(shown, "://") {
		shown = reduceText(shown, hostOnly)
	}

	if !anyChanged && shown == msg {
		return false, err
	}

	return true, newTextError(err, shown, cleaned, multi)
}

// children are the errors that err wraps, and whether it wraps many (Unwrap() []error).
func children(err error) ([]error, bool) {
	if branches, ok := errtree.Branches(err); ok {
		kids := make([]error, 0, len(branches))

		for _, kid := range branches {
			if kid != nil {
				kids = append(kids, kid)
			}
		}

		return kids, true
	}

	kid := errors.Unwrap(err)
	if kid == nil {
		return nil, false
	}

	return []error{kid}, false
}

// urlErrorOf is err as a [*url.Error], when it is one itself: the walk of a tree looks at each error, where
// [errors.As] goes down the chain.
func urlErrorOf(err any) (*url.Error, bool) {
	urlErr, ok := err.(*url.Error)

	return urlErr, ok
}

func cleanURLError(urlErr *url.Error, hostOnly bool) (bool, error) {
	if urlErr.Op == "parse" {
		// The causes of url.Parse quote a part of the raw input (for example `invalid port ":secret" after
		// host` when the password of "https://user:secret" is read as a port), and the input can not be
		// trusted to be free of credentials. The cause is dropped instead of being pattern matched.
		redacted := urlErr.URL == RedactedURL && errors.Is(urlErr.Err, errInvalidURL)

		return !redacted, &url.Error{Op: urlErr.Op, URL: RedactedURL, Err: errInvalidURL}
	}

	causeChanged, cause := clean(urlErr.Err, hostOnly)

	// the redirect target is quoted, possibly without a scheme.
	if urlErr.Err != nil && !errtree.Causeless(urlErr.Err) && strings.Contains(urlErr.Err.Error(), "Location header") {
		cause, causeChanged = errInvalidLocationHeaderIn, true
	}

	reducedURL := reduceRaw(urlErr.URL, hostOnly)
	if !causeChanged && reducedURL == urlErr.URL {
		return false, urlErr
	}

	return true, &url.Error{Op: urlErr.Op, URL: reducedURL, Err: cause}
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

// reducedError is the text of an error that replaces one whose text held a URL. It has no Timeout and no Temporary:
// those methods would hide the ones of an error under it from [errors.As].
type reducedError struct {
	text string
}

func (e *reducedError) Error() string { return e.text }

func (e *reducedError) GoString() string { return e.text }

// textError is an error with the reduced text of the error it replaces, that wraps the safe error under it: [errors.Is]
// and [errors.As] still reach it.
type textError struct {
	*reducedError

	err error
}

func (e *textError) Unwrap() error { return e.err }

// joinTextError is [textError] for an error that wraps many.
type joinTextError struct {
	*reducedError

	errs []error
}

func (e *joinTextError) Unwrap() []error { return e.errs }

// netTextError is [textError] for an error that is a [net.Error] itself: it answers Timeout and Temporary as the
// replaced error did, taken when it was replaced.
type netTextError struct {
	textError

	timeout   bool
	temporary bool
}

func (e *netTextError) Timeout() bool { return e.timeout }

func (e *netTextError) Temporary() bool { return e.temporary }

// netJoinTextError is [netTextError] for an error that wraps many.
type netJoinTextError struct {
	joinTextError

	timeout   bool
	temporary bool
}

func (e *netJoinTextError) Timeout() bool { return e.timeout }

func (e *netJoinTextError) Temporary() bool { return e.temporary }

type netError interface {
	error
	Timeout() bool
	Temporary() bool
}

// newTextError replaces orig by an error with text, over the safe errors kids that orig wrapped. The node has Timeout
// and Temporary exactly when orig has them.
func newTextError(orig error, text string, kids []error, multi bool) error {
	base := &reducedError{text: text}

	var node any = orig // the node itself is asked, not the chain under it

	asked, isNet := node.(netError)

	switch {
	case multi && isNet:
		node := &netJoinTextError{timeout: asked.Timeout(), temporary: asked.Temporary()}
		node.reducedError, node.errs = base, kids

		return node
	case multi:
		return &joinTextError{reducedError: base, errs: kids}
	}

	plain := textError{reducedError: base}
	if len(kids) == 1 {
		plain.err = kids[0]
	}

	if isNet {
		node := &netTextError{timeout: asked.Timeout(), temporary: asked.Temporary()}
		node.reducedError, node.err = plain.reducedError, plain.err

		return node
	}

	return &plain
}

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

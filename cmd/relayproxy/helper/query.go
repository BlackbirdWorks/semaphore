package helper

import (
	"fmt"
	"net/url"
	"strings"
)

// QueryValue returns the first value of the parameter of a raw query, like [url.Values.Get] of [url.ParseQuery] does: a
// pair that does not parse (a bad escape, a semicolon) is skipped. It builds no map: the cost of a query that does
// not carry the parameter is a scan, whatever its size, and nothing else is allocated for it. The key of a stream
// comes through it, so a client can make the relay read a long query for nothing.
func QueryValue(rawQuery, name string) string {
	for rawQuery != "" {
		var pair string

		pair, rawQuery, _ = strings.Cut(rawQuery, "&")
		if pair == "" || strings.Contains(pair, ";") {
			continue
		}

		key, value, _ := strings.Cut(pair, "=")
		if key != name {
			// the name of the parameter has no escape in the common case; one that has is decoded below.
			if !hasEscape(key) {
				continue
			}
		}

		decodedKey, err := queryUnescape(key)
		if err != nil || decodedKey != name {
			continue
		}

		decodedValue, err := queryUnescape(value)
		if err != nil {
			continue
		}

		return decodedValue
	}

	return ""
}

// hasEscape reports whether a query component holds an escape: a percent sign or a plus. It uses the vectorised byte
// search: a key of 64 KiB is checked in a few microseconds.
func hasEscape(text string) bool {
	return strings.IndexByte(text, '%') >= 0 || strings.IndexByte(text, '+') >= 0
}

// queryUnescape is [url.QueryUnescape] with a fast path: a component without an escape is returned as it is, without
// the byte by byte scan of the decoder.
func queryUnescape(text string) (string, error) {
	if !hasEscape(text) {
		return text, nil
	}

	decoded, err := url.QueryUnescape(text)
	if err != nil {
		return "", fmt.Errorf("unescaping a query component: %w", err)
	}

	return decoded, nil
}

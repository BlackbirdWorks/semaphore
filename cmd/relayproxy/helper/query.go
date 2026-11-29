package helper

import (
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
			if !strings.ContainsAny(key, "%+") {
				continue
			}
		}

		decodedKey, err := url.QueryUnescape(key)
		if err != nil || decodedKey != name {
			continue
		}

		decodedValue, err := url.QueryUnescape(value)
		if err != nil {
			continue
		}

		return decodedValue
	}

	return ""
}

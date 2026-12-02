package bootstrap

import (
	"strconv"
	"strings"
)

// defaultFlagSet checks the `flags` section: the flag set that the file defines itself.
func (v *validator) defaultFlagSet() {
	def := v.cfg.Flags
	if def == nil {
		return
	}

	if len(def.Sources) == 0 {
		v.failf("flags.sources", ErrMissingValue, "name at least one flag file or prefix")
	}

	v.flagEntries("flags.sources", def.Sources)
	v.flagEntries("flags.segments", def.Segments)

	seen := map[string]int{}

	for i, key := range def.APIKeys {
		path := "flags.apiKeys[" + strconv.Itoa(i) + "]"

		if strings.TrimSpace(key) == "" {
			v.failf(path, ErrInvalidValue, "an API key is not empty")

			continue
		}

		if first, dup := seen[key]; dup {
			v.failf(path, ErrDuplicateKey, "the same API key as flags.apiKeys[%d]", first)
		}

		seen[key] = i
	}
}

// flagEntries checks the entries of the sources or the segments of the default flag set.
func (v *validator) flagEntries(path string, entries []FlagEntry) {
	for i, entry := range entries {
		base := path + "[" + strconv.Itoa(i) + "]"

		conn, ok := v.connectionRef(
			base+".connection",
			entry.Connection,
			TypeS3,
			TypeFile,
			TypeGoogleStorage,
			TypeAzureBlobStorage,
			TypeHTTP,
		)
		if ok && conn.S3 != nil && conn.S3.Bucket == "" {
			v.failf(base+".connection", ErrMissingValue, "connection %q sets no bucket", entry.Connection)
		}

		if ok && conn.HTTP != nil && entry.Prefix != "" {
			v.failf(base+".prefix", ErrNotAllowed, errHTTPPrefix, entry.Connection)
		}

		if (entry.Key == "") == (entry.Prefix == "") {
			v.failf(base, ErrInvalidValue, "set exactly one of key and prefix")
		}

		for _, text := range []string{entry.Key, entry.Prefix} {
			if strings.HasPrefix(text, "/") || strings.ContainsRune(text, 0) || strings.Contains(text, "..") {
				v.failf(base, ErrInvalidValue, "expected a key without a leading slash and without ..")
			}
		}
	}
}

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

	v.flagEntries("flags.sources", def.Sources, true)
	v.flagEntries("flags.segments", def.Segments, false)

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
func (v *validator) flagEntries(path string, entries []FlagEntry, toml bool) {
	for i, entry := range entries {
		base := path + "[" + strconv.Itoa(i) + "]"

		conn, ok := v.connectionRef(
			base+".connection",
			entry.Connection,
			TypeS3,
			TypeFile,
			TypeGoogleStorage,
			TypeAzureBlobStorage,
			TypeKubernetesConfigMap,
			TypeRedis,
			TypeMongoDB,
			TypeHTTP,
			TypeGitHub,
			TypeGitLab,
			TypeBitbucket,
		)
		if ok && conn.S3 != nil && conn.S3.Bucket == "" {
			v.failf(base+".connection", ErrMissingValue, "connection %q sets no bucket", entry.Connection)
		}

		if ok && conn.KeyOnly() && entry.Prefix != "" {
			v.failf(base+".prefix", ErrNotAllowed, errHTTPPrefix, entry.Connection)
		}

		if ok {
			v.connectionPlace(base, &entry, conn)
		}

		if (entry.Key == "") == (entry.Prefix == "") {
			v.failf(base, ErrInvalidValue, "set exactly one of key and prefix")
		}

		v.flagEntryPlace(base, &entry, toml)
	}
}

// connectionPlace checks the key and the prefix of an entry against the rules of the store of its connection.
func (v *validator) connectionPlace(base string, entry *FlagEntry, conn Connection) {
	switch {
	case entry.Key != "" && conn.Cloud.MongoDB() != nil && conn.Cloud.Mongo.keyProblem(entry.Key) != "":
		v.failf(base+".key", ErrInvalidValue, "%s", conn.Cloud.Mongo.keyProblem(entry.Key))
	case conn.Redis != nil:
		v.redisPlace(base, entry.Key, entry.Prefix)
	}
}

// flagEntryPlace checks the key and the prefix of one entry: where the files are, and the format of a key.
func (v *validator) flagEntryPlace(base string, entry *FlagEntry, toml bool) {
	if entry.Key != "" && !flagKeyExtension(entry.Key, toml) {
		v.failf(base+".key", ErrInvalidValue, "expected a file the relay reads: %s", flagKeyFormats(toml))
	}

	for _, text := range []string{entry.Key, entry.Prefix} {
		if strings.HasPrefix(text, "/") || strings.ContainsRune(text, 0) || strings.Contains(text, "..") {
			v.failf(base, ErrInvalidValue, "expected a key without a leading slash and without ..")
		}
	}
}

// flagKeyExtension tells whether the relay reads a file with this key: the format comes from the extension. Flag files
// may be toml too; the files of the segments are yaml or json.
func flagKeyExtension(key string, toml bool) bool {
	ext := ""
	if dot := strings.LastIndexByte(key, '.'); dot >= 0 {
		ext = strings.ToLower(key[dot:])
	}

	switch ext {
	case ".yaml", ".yml", ".json":
		return true
	case ".toml":
		return toml
	}

	return false
}

// flagKeyFormats names the extensions that flagKeyExtension accepts.
func flagKeyFormats(toml bool) string {
	if toml {
		return ".yaml, .yml, .json or .toml"
	}

	return ".yaml, .yml or .json"
}

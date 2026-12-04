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

// databaseKey checks the key of a flag source of a mongodb, postgresql or dynamodb connection: it names a collection or
// table.
func (v *validator) databaseKey(path, key string, conn Connection) {
	if key == "" {
		return
	}

	var problem string

	switch {
	case conn.Cloud.MongoDB() != nil:
		problem = conn.Cloud.Mongo.keyProblem(key)
	case conn.Cloud.PostgreSQL() != nil:
		problem = conn.Cloud.Postgres.keyProblem(key)
	case conn.Cloud.DynamoDB() != nil:
		problem = conn.Cloud.Dynamo.keyProblem(key)
	}

	if problem != "" {
		v.failf(path, ErrInvalidValue, "%s", problem)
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
			TypeValkey,
			TypeMongoDB,
			TypePostgreSQL,
			TypeDynamoDB,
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
			v.redisPlaceOf(base, &entry, conn)
			v.databaseKey(base+".key", entry.Key, conn)
		}

		if (entry.Key == "") == (entry.Prefix == "") {
			v.failf(base, ErrInvalidValue, "set exactly one of key and prefix")
		}

		v.flagEntryPlace(base, &entry, toml)
	}
}

// redisPlaceOf checks the key and the prefix of an entry of a redis connection against the rules of its store.
func (v *validator) redisPlaceOf(base string, entry *FlagEntry, conn Connection) {
	if conn.Redis != nil || conn.Valkey != nil {
		v.redisPlace(base, entry.Key, entry.Prefix)
		v.valkeyFlagSource(base+".connection", entry.Connection, conn.Valkey)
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

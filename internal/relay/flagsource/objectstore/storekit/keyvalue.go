package storekit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// ClusterSlots is the number of hash slots of a Redis or Valkey cluster.
const ClusterSlots = 16384

// OversizeMarker is the marker of a flag file larger than the maximum object size: it never equals a content hash.
const OversizeMarker = "oversize"

// globMeta are the characters of the pattern of MATCH that a prefix must not carry as they are.
const globMeta = `\*?[]`

// The shared rules of the stores of string keys (Redis and Valkey): the layout of the keys, the ETag, the virtual flag
// files of the layout of GO Feature Flag and the pages of a listing. The stores differ in their client only.

// ErrFlagNotJSON is the cause of a value of a flag file that is not JSON. A store wraps it in a result of its own.
var ErrFlagNotJSON = errors.New("objectstore: a value of a flag file is not JSON")

// ErrNoPrimary is the cause of a scan of a cluster that reached no primary: the listing is not complete, and an empty
// listing would read as every object deleted.
var ErrNoPrimary = errors.New("objectstore: the scan of the cluster reached no primary")

// ErrSlotsUncovered is the cause of a scan of a cluster whose slot ranges do not cover every slot: the primaries that
// the view names hold only part of the keys, and a short listing would read as the keys of the rest deleted.
var ErrSlotsUncovered = errors.New("objectstore: the slot ranges of the cluster do not cover every slot")

// KeyFlagFile is a virtual flag file: the keys under Prefix are the flags of one flag file named Key, one flag for each
// key, as GO Feature Flag lays them out in Redis.
type KeyFlagFile struct {
	// Key is the name a source reads the flag file by: a clean relative key that ends in .json. It stands in front of
	// a real key of the same name.
	Key string
	// Prefix is the prefix of the keys that hold one flag each. The flag is named by the key without the prefix. Empty
	// takes every key of the database.
	Prefix string
}

// FlagDocument builds the document of a virtual flag file: one JSON object, the key without the prefix is the name of
// a flag, its value the flag.
type FlagDocument struct {
	prefix string
	doc    bytes.Buffer
	limit  int64
	flags  int
}

// KeyListConfig configures [ListKeys] for a string-key store (Redis or Valkey).
type KeyListConfig struct {
	Virtual         map[string]string
	Scan            func(ctx context.Context, prefix string) ([]string, error)
	DescribePlain   func(ctx context.Context, keys []string) (map[string]objectstore.ListEntry, error)
	DescribeVirtual func(ctx context.Context, name string) (objectstore.ListEntry, error)
}

// KeyBatchConfig configures [DescribeKeyBatches] for a string-key store (Redis or Valkey).
type KeyBatchConfig struct {
	IsChanged     func(error) bool
	DescribeBatch func(ctx context.Context, batch []string) (map[string]objectstore.ListEntry, error)
	ClassifyCtx   func(context.Context, error) error
	Exhausted     func(error) error
	Backoff       time.Duration
	BatchSize     int
	Retries       int
}

// NoPrimaryScanned is the failure of a cluster scan that reached no primary: retryable, so that the last good state of
// the flag sets is kept.
func NoPrimaryScanned() error {
	return &objectstore.FetchError{Err: ErrNoPrimary, Reason: objectstore.ReasonError, Retryable: true}
}

// CheckSlotCoverage fails the listing of a cluster whose ranges of slots cover covered slots, not all of them
// (ClusterSlots): a cluster in a failover or a resharding, or a node that sees only part of it. The failure is
// retryable, so that the last good state of the flag sets is kept.
func CheckSlotCoverage(covered int64) error {
	if covered == ClusterSlots {
		return nil
	}

	return &objectstore.FetchError{Err: ErrSlotsUncovered, Reason: objectstore.ReasonError, Retryable: true}
}

// KeyPattern is the MATCH of the keys that start with prefix: its glob characters are taken as they are.
func KeyPattern(prefix string) string {
	var out strings.Builder

	for i := range len(prefix) {
		if strings.IndexByte(globMeta, prefix[i]) >= 0 {
			_ = out.WriteByte('\\')
		}

		_ = out.WriteByte(prefix[i])
	}

	_ = out.WriteByte('*')

	return out.String()
}

// ValueHash is the ETag and the marker of a value: its SHA-256.
func ValueHash(value []byte) string {
	sum := sha256.Sum256(value)

	return hex.EncodeToString(sum[:])
}

// ValidKeyPrefix reports whether a prefix of keys can be asked for: no control character, and short enough to name a
// key.
func ValidKeyPrefix(prefix string) bool {
	return len(prefix) <= MaxCloudKeyBytes && !strings.ContainsFunc(prefix, unicode.IsControl)
}

// KeyFlagFiles checks the virtual flag files of a store and returns their prefixes by key.
func KeyFlagFiles(files []KeyFlagFile) (map[string]string, error) {
	virtual := make(map[string]string, len(files))

	for _, file := range files {
		_, dup := virtual[file.Key]

		switch {
		case !ValidCloudKey(file.Key) || !strings.HasSuffix(strings.ToLower(file.Key), ".json"):
			return nil, fmt.Errorf("%w: a flag file key is a clean relative key that ends in .json",
				objectstore.ErrInvalidConfig)
		case dup:
			return nil, fmt.Errorf("%w: two flag files have the same key", objectstore.ErrInvalidConfig)
		case !ValidKeyPrefix(file.Prefix):
			return nil, fmt.Errorf("%w: a flag file prefix is not usable", objectstore.ErrInvalidConfig)
		}

		virtual[file.Key] = file.Prefix
	}

	return virtual, nil
}

// NewFlagDocument starts the document of the keys under prefix, of at most limit bytes.
func NewFlagDocument(prefix string, limit int64) *FlagDocument {
	d := &FlagDocument{prefix: prefix, limit: max(limit, 0)}
	_ = d.doc.WriteByte('{')

	return d
}

// Add adds the flag of a key. A value that is no JSON is [ErrFlagNotJSON]; a document over the limit is
// [objectstore.ErrTooLarge].
func (d *FlagDocument) Add(key string, value []byte) error {
	name, err := json.Marshal(strings.TrimPrefix(key, d.prefix), jsonkit.Readable())
	if err != nil {
		return ErrFlagNotJSON
	}

	flag := jsontext.Value(bytes.Clone(value))

	err = flag.Compact(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	if err != nil {
		return ErrFlagNotJSON
	}

	if d.flags > 0 {
		_ = d.doc.WriteByte(',')
	}

	_, _ = d.doc.Write(name)
	_ = d.doc.WriteByte(':')
	_, _ = d.doc.Write(flag)

	d.flags++

	// Account for the closing '}' appended by Bytes.
	if int64(d.doc.Len())+1 > d.limit {
		return objectstore.ErrTooLarge
	}

	return nil
}

// Bytes closes the document and returns it.
func (d *FlagDocument) Bytes() []byte {
	_ = d.doc.WriteByte('}')

	return d.doc.Bytes()
}

// ListNames are the names of a listing, sorted: the keys that a Get can read, and the flag files whose key is under
// the prefix, below the folder of the delimiter.
func ListNames(scanned []string, virtual map[string]string, req *objectstore.ListRequest) []string {
	seen := make(map[string]struct{}, len(scanned)+len(virtual))
	names := make([]string, 0, len(scanned)+len(virtual))

	keep := func(name string) {
		_, dup := seen[name]
		if dup || !strings.HasPrefix(name, req.Prefix) || !ValidCloudKey(name) ||
			(req.Delimiter != "" && strings.Contains(name[len(req.Prefix):], req.Delimiter)) {
			return
		}

		seen[name] = struct{}{}
		names = append(names, name)
	}

	for name := range virtual {
		keep(name)
	}

	for _, key := range scanned {
		keep(key)
	}

	slices.Sort(names)

	return names
}

// ListPage is the page of the sorted names that the request asks for, and the token of the next one (the last name of
// the page), empty for the last page. The token of a request is the last name of the page before.
func ListPage(names []string, req *objectstore.ListRequest) ([]string, string) {
	if req.Token != "" {
		start, _ := slices.BinarySearch(names, req.Token)
		if start < len(names) && names[start] == req.Token {
			start++
		}

		names = names[start:]
	}

	if size := objectstore.PageSize(req.Limit); len(names) > size {
		return names[:size], names[size-1]
	}

	return names, ""
}

// ListKeys scans keys under req.Prefix, selects a page including virtual flag files, and describes each entry.
func ListKeys(
	ctx context.Context, req objectstore.ListRequest, cfg KeyListConfig,
) (objectstore.ListPage, error) {
	scanned, err := cfg.Scan(ctx, req.Prefix)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	names, next := ListPage(ListNames(scanned, cfg.Virtual, &req), &req)

	plain := make([]string, 0, len(names))

	for _, name := range names {
		if _, virtual := cfg.Virtual[name]; !virtual {
			plain = append(plain, name)
		}
	}

	found, err := cfg.DescribePlain(ctx, plain)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	entries := make([]objectstore.ListEntry, 0, len(names))

	for _, name := range names {
		if _, virtual := cfg.Virtual[name]; !virtual {
			if entry, ok := found[name]; ok {
				entries = append(entries, entry)
			}

			continue
		}

		entry, descErr := cfg.DescribeVirtual(ctx, name)

		switch {
		case errors.Is(descErr, objectstore.ErrNotFound):
			continue
		case descErr != nil:
			return objectstore.ListPage{}, descErr
		}

		entries = append(entries, entry)
	}

	return objectstore.ListPage{Next: next, Entries: entries}, nil
}

// DescribeKeyBatches describes keys in bounded batches with reread retries on concurrent mutation.
func DescribeKeyBatches(
	ctx context.Context, keys []string, cfg KeyBatchConfig,
) (map[string]objectstore.ListEntry, error) {
	found := make(map[string]objectstore.ListEntry, len(keys))

	for start := 0; start < len(keys); start += cfg.BatchSize {
		batch := keys[start:min(start+cfg.BatchSize, len(keys))]

		var part map[string]objectstore.ListEntry

		err := Reread(ctx, cfg.Retries, cfg.Backoff, cfg.IsChanged, func() error {
			var readErr error

			part, readErr = cfg.DescribeBatch(ctx, batch)

			return readErr
		})
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, context.Cause(ctx)) {
				return nil, cfg.ClassifyCtx(ctx, err)
			}

			return nil, cfg.Exhausted(err)
		}

		maps.Copy(found, part)
	}

	return found, nil
}

// EntryFromContent converts a fetched object body (or ErrTooLarge) into a [objectstore.ListEntry].
func EntryFromContent(name string, value []byte, err error, maxBytes int64) (objectstore.ListEntry, error) {
	if errors.Is(err, objectstore.ErrTooLarge) {
		return objectstore.ListEntry{Key: name, Marker: OversizeMarker, Size: maxBytes + 1}, nil
	}

	if err != nil {
		return objectstore.ListEntry{}, err
	}

	return objectstore.ListEntry{Key: name, Marker: ValueHash(value), Size: int64(len(value))}, nil
}

package postgresstore

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// memberOverhead is what a member adds to the document at the least besides its name and value: the two quotes of the
// name and the colon. The count never goes over the size of the document, so a read stops early only for a file that
// is over the limit.
const memberOverhead = 3

// flagSet is the answer of one read: the virtual flag file, and what was left out of it.
type flagSet struct {
	body []byte
	// notFlag counts the rows without a name, without a JSON object in the config column, or that cannot be read.
	notFlag int
	// replaced counts the rows that another row of the same flag name replaced.
	replaced int
}

// builder collects the rows of one table. The flag set file is the JSON object of the names and the definitions, with
// the names in order and every definition in the canonical form of RFC 8785, so that the same rows give the same bytes
// whatever the order they were read in (the SHA-256 of the file is its ETag).
type builder struct {
	flags    map[string]jsontext.Value
	sizes    map[string]int64
	limit    int64
	total    int64
	rows     int
	notFlag  int
	replaced int
}

func newBuilder(limit int64) *builder {
	return &builder{flags: map[string]jsontext.Value{}, sizes: map[string]int64{}, limit: limit}
}

// skip counts a row without a name.
func (b *builder) skip() {
	b.rows++
	b.notFlag++
}

// add takes one row, as GO Feature Flag reads it: the name column names the flag and the config column holds its
// definition. A row whose config is no JSON object is left out and counted. Rows of one flag name are resolved by the
// content, not by the order they were read in: the definition that sorts last (as bytes) is the one that is used. It
// fails with [objectstore.ErrTooLarge] as soon as the file would be over the limit, so that the store never holds much
// more than the limit.
func (b *builder) add(name string, config []byte) error {
	b.rows++

	definition, isObject := canonicalObject(config)
	if !isObject {
		b.notFlag++

		return nil
	}

	if old, again := b.flags[name]; again {
		b.replaced++

		if bytes.Compare(old, definition) >= 0 {
			return nil
		}

		b.total -= b.sizes[name]
	}

	size := int64(len(name)+len(definition)) + memberOverhead

	b.flags[name], b.sizes[name] = definition, size
	b.total += size

	if b.total > b.limit {
		return objectstore.ErrTooLarge
	}

	return nil
}

// canonicalObject is the JSON object of config in canonical form, and false for a config that is no JSON object (or
// NULL).
func canonicalObject(config []byte) (jsontext.Value, bool) {
	definition := jsontext.Value(bytes.Clone(config))
	if definition.Kind() != '{' {
		return nil, false
	}

	err := definition.Canonicalize()

	return definition, err == nil
}

// finish writes the flag set file.
func (b *builder) finish() (*flagSet, error) {
	body, err := json.Marshal(b.flags, jsonkit.Wire())
	if err != nil {
		return nil, &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	return &flagSet{body: body, notFlag: b.notFlag, replaced: b.replaced}, nil
}

// report logs what the file leaves out of the table, once when it appears or when a count changes (the poll of an
// unchanged table logs nothing). It names the table and counts; nothing of a row.
func (f *flagSet) report(ctx context.Context, seen *storekit.LeftOut, table string) {
	logger := logctx.From(ctx)

	switch seen.Observe(table, f.notFlag, f.replaced) {
	case storekit.LeftOutSame:
		return
	case storekit.LeftOutCleared:
		logger.LogAttrs(ctx, slog.LevelInfo, "postgresql table: no rows are left out any more",
			slog.String("table", table))

		return
	case storekit.LeftOutChanged:
	}

	if f.notFlag > 0 {
		logger.LogAttrs(ctx, slog.LevelError,
			"postgresql table: rows without a flag name or without a JSON object as config are left out",
			slog.String("table", table), slog.Int("rows", f.notFlag))
	}

	if f.replaced > 0 {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"postgresql table: a flag name is used by several rows, the definition that sorts last is used",
			slog.String("table", table), slog.Int("replaced", f.replaced))
	}
}

package mongostore

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"

	"go.mongodb.org/mongo-driver/bson"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
)

const (
	// flagField holds the name of the flag in its document; the other fields are the definition.
	flagField = "flag"
	// idField is the identifier MongoDB adds to every document. It is no part of a flag and is left out.
	idField = "_id"
	// memberOverhead is what a member adds to the document at the least besides its name and value: the two quotes of the
	// name and the colon. The count never goes over the size of the document, so a read stops early only for a file that
	// is over the limit.
	memberOverhead = 3
)

// flagSet is the answer of one read: the virtual flag set file, and what was left out of it.
type flagSet struct {
	body []byte
	// notFlag counts the documents without a flag field, with one that is no string, or that JSON cannot hold.
	notFlag int
	// replaced counts the documents that a later document of the same flag name replaced.
	replaced int
}

// builder collects the documents of one collection. The flag set file is the JSON object of the names and the
// definitions, with the names in order, so that the same documents give the same bytes whatever the order they were read
// in (the SHA-256 of the file is its ETag).
type builder struct {
	flags     map[string]jsontext.Value
	sizes     map[string]int64
	limit     int64
	total     int64
	documents int
	notFlag   int
	replaced  int
}

func newBuilder(limit int64) *builder {
	return &builder{flags: map[string]jsontext.Value{}, sizes: map[string]int64{}, limit: limit}
}

// add takes one document, as GO Feature Flag reads it: the flag field names the flag and is removed, the other fields
// are the definition. A document without a flag field, with one that is no string, or that is no JSON is left out
// and counted. A name that is read again takes the later document, which is the one with the greater _id, because the
// find sorts by _id. It fails with [objectstore.ErrTooLarge] as soon as the file would be over the limit, so that the
// store never holds much more than the limit.
func (b *builder) add(raw bson.Raw) error {
	b.documents++

	var doc bson.M

	err := bson.Unmarshal(raw, &doc)
	if err != nil {
		b.notFlag++

		return nil //nolint:nilerr // a document that cannot be decoded is left out like one without a flag
	}

	name, isString := doc[flagField].(string)
	if !isString {
		b.notFlag++

		return nil
	}

	delete(doc, flagField)
	delete(doc, idField)

	definition, err := json.Marshal(doc, json.Deterministic(true))
	if err != nil {
		b.notFlag++

		return nil //nolint:nilerr // a document that JSON cannot hold (NaN) is left out like one without a flag
	}

	if old, again := b.sizes[name]; again {
		b.total -= old
		b.replaced++
	}

	size := int64(len(name)+len(definition)) + memberOverhead

	b.flags[name], b.sizes[name] = definition, size
	b.total += size

	if b.total > b.limit {
		return objectstore.ErrTooLarge
	}

	return nil
}

// finish writes the flag set file.
func (b *builder) finish() (*flagSet, error) {
	body, err := json.Marshal(b.flags, json.Deterministic(true))
	if err != nil {
		return nil, &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	return &flagSet{body: body, notFlag: b.notFlag, replaced: b.replaced}, nil
}

// report logs what the file leaves out of the collection, once for every state that is served (an unchanged collection
// is answered before this). It names the collection and counts; nothing of a document.
func (f *flagSet) report(ctx context.Context, logger *slog.Logger, database, collection string) {
	logger = nilguard.LoggerOrDiscard(logger)

	if f.notFlag > 0 {
		logger.LogAttrs(ctx, slog.LevelError, "mongodb collection: documents without a string flag field are left out",
			slog.String("database", database), slog.String("collection", collection),
			slog.Int("documents", f.notFlag))
	}

	if f.replaced > 0 {
		logger.LogAttrs(ctx, slog.LevelWarn, "mongodb collection: a flag name is used by several documents, the one with the greatest _id is used",
			slog.String("database", database), slog.String("collection", collection),
			slog.Int("replaced", f.replaced))
	}
}

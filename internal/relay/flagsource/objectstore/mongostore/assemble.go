package mongostore

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"log/slog"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	// flagField holds the name of the flag in its document; the other fields are the definition.
	flagField = "flag"
	// idField is the identifier MongoDB adds to every document. It is no part of a flag and is left out.
	idField = "_id"
)

// flagSet is the answer of one read: the virtual flag file, and what was left out of it.
type flagSet struct {
	body []byte
	// notFlag counts the documents without a flag field, with one that is no string, or that JSON cannot hold.
	notFlag int
	// replaced counts the documents that a later document of the same flag name replaced.
	replaced int
}

// builder collects the documents of one collection. The flag set file is the JSON object of the names and the
// definitions, with the names in order, so that the same documents give the same bytes whatever the order they were
// read in (the SHA-256 of the file is its ETag).
type builder struct {
	file      *storekit.FlagFile
	documents int
	notFlag   int
	replaced  int
}

func newBuilder(limit int64) *builder {
	return &builder{file: storekit.NewFlagFile(limit)}
}

// add takes one document, as GO Feature Flag reads it: the flag field names the flag and is removed, the other fields
// are the definition. A document without a flag field, with one that is no string, or that is no JSON is left out
// and counted. A name that is read again takes the later document, which is the one with the greater _id, because the
// find sorts by _id. It fails with [objectstore.ErrTooLarge] as soon as the file would be over the limit, so that the
// store never holds much more than the limit.
func (b *builder) add(raw bson.Raw) error {
	b.documents++

	name, definition, ok := flagOf(raw)
	if !ok {
		b.notFlag++

		return nil
	}

	if _, again := b.file.Definition(name); again {
		b.replaced++
	}

	err := b.file.Put(name, definition)
	if err != nil {
		return fmt.Errorf("mongodb flag file: %w", err)
	}

	return nil
}

// flagOf is the name and the JSON definition of the flag of a document, and false for a document that is no flag: one
// that cannot be decoded, has no string flag field, or holds a value that JSON cannot hold (NaN).
func flagOf(raw bson.Raw) (string, jsontext.Value, bool) {
	var doc bson.M

	// DefaultDocumentM: a nested document is a map, as with driver v1, so its keys come out sorted and the bytes (and the
	// ETag) of a flag set do not depend on the order of the fields in the collection.
	decoder := bson.NewDecoder(bson.NewDocumentReader(bytes.NewReader(raw)))
	decoder.DefaultDocumentM()

	if decoder.Decode(&doc) != nil {
		return "", nil, false
	}

	name, isString := doc[flagField].(string)
	if !isString {
		return "", nil, false
	}

	delete(doc, flagField)
	delete(doc, idField)

	definition, err := json.Marshal(doc, jsonkit.Wire())
	if err != nil {
		return "", nil, false
	}

	return name, definition, true
}

// finish writes the flag set file.
func (b *builder) finish() (*flagSet, error) {
	body, err := b.file.Marshal()
	if err != nil {
		return nil, &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	return &flagSet{body: body, notFlag: b.notFlag, replaced: b.replaced}, nil
}

// report logs what the file leaves out of the collection, once for every state that is served (an unchanged collection
// is answered before this). It names the collection and counts; nothing of a document.
func (f *flagSet) report(ctx context.Context, database, collection string) {
	logger := logctx.From(ctx)

	if f.notFlag > 0 {
		logger.LogAttrs(ctx, slog.LevelError, "mongodb collection: documents without a string flag field are left out",
			slog.String("database", database), slog.String("collection", collection), slog.Int("documents", f.notFlag))
	}

	if f.replaced > 0 {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"mongodb collection: a flag name is used by several documents, the one with the greatest _id is used",
			slog.String("database", database), slog.String("collection", collection),
			slog.Int("replaced", f.replaced))
	}
}

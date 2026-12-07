package mongostore

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	// flagField holds the name of the flag in its document; the other fields are the definition.
	flagField = "flag"
	// idField is the identifier MongoDB adds to every document. It is no part of a flag and is left out.
	idField = "_id"
	// updatedField is the field that holds the update time of a document. A collection opts in to incremental reads by
	// an index of this name (see updatedIndex), and then by having it as a BSON Date in every document.
	updatedField = "updatedAt"
)

// document is one document of a collection as the store reads it.
type document struct {
	name       string
	definition jsontext.Value
	// updated is the update time in UTC milliseconds, zero when the document has none.
	updated int64
	// named is true for a document with a string flag field; readable is true when its definition is JSON.
	named    bool
	readable bool
	// stamped is true when updatedAt is a BSON Date.
	stamped bool
}

// parseDocument reads one document, as GO Feature Flag reads it: the flag field names the flag and is removed, the
// other fields are the definition. In a collection that opted in (strip), a Date in updatedAt is the update time and is
// no part of the definition; in any other collection, and for any other value of that field, it stays in the definition,
// as it did before the field had a meaning. A document that cannot be decoded, or has
// no string flag field, is not named; one that holds a value that JSON cannot hold (NaN) is named and not readable.
func parseDocument(raw bson.Raw, strip bool) document {
	var doc bson.M

	// DefaultDocumentM: a nested document is a map, as with driver v1, so its keys come out sorted and the bytes (and the
	// ETag) of a flag set do not depend on the order of the fields in the collection.
	decoder := bson.NewDecoder(bson.NewDocumentReader(bytes.NewReader(raw)))
	decoder.DefaultDocumentM()

	if decoder.Decode(&doc) != nil {
		return document{}
	}

	name, isString := doc[flagField].(string)
	if !isString {
		return document{}
	}

	out := document{name: name, named: true}

	stamp, isDate := doc[updatedField].(bson.DateTime)
	if strip && isDate {
		out.stamped, out.updated = true, int64(stamp)

		delete(doc, updatedField)
	}

	delete(doc, flagField)
	delete(doc, idField)

	definition, err := json.Marshal(doc, jsonkit.Wire())
	if err != nil {
		return out
	}

	out.definition, out.readable = definition, true

	return out
}

// report logs what a full read leaves out of the file, once for every state that is served (an unchanged collection
// is answered before this). It names the collection and counts; nothing of a document.
func (h *harvest) report(ctx context.Context, database, collection string) {
	logger := logctx.From(ctx)

	if h.notFlag > 0 {
		logger.LogAttrs(ctx, slog.LevelError, "mongodb collection: documents without a string flag field are left out",
			slog.String("database", database), slog.String("collection", collection), slog.Int("documents", h.notFlag))
	}

	if h.replaced > 0 {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"mongodb collection: a flag name is used by several documents, the one with the greatest _id is used",
			slog.String("database", database), slog.String("collection", collection),
			slog.Int("replaced", h.replaced))
	}
}

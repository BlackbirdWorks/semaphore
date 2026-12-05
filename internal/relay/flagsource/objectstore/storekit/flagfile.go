package storekit

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// memberOverhead is what a member adds to the document at the least besides its name and value: the two quotes of the
// name and the colon.
const memberOverhead = 3

// FlagFile collects the flags of a store that holds one document or row for each flag (MongoDB, PostgreSQL) into the
// virtual flag file: the JSON object of the names and the definitions, with the names in order, so that the same flags
// give the same bytes whatever the order they were read in.
//
// It counts the size of the file while it is built, so that a read stops as soon as the file would be over the limit
// and the store never holds much more than the limit. The count of a member is the length of its name and its
// definition plus [memberOverhead] (the quotes of the name and the colon): it never goes over the real size of the
// member (the separating comma is not counted), so a read stops early only for a file that is over the limit. A flag
// that is replaced by a later one gives its size back.
type FlagFile struct {
	flags map[string]jsontext.Value
	sizes map[string]int64
	limit int64
	total int64
}

// NewFlagFile returns an empty file that holds at most limit bytes.
func NewFlagFile(limit int64) *FlagFile {
	return &FlagFile{flags: map[string]jsontext.Value{}, sizes: map[string]int64{}, limit: limit}
}

// Definition returns the definition that the file holds for the flag, and whether it has one.
func (f *FlagFile) Definition(name string) (jsontext.Value, bool) {
	definition, found := f.flags[name]

	return definition, found
}

// Put sets the definition of the flag, replacing the one it had. It fails with [objectstore.ErrTooLarge] as soon as the
// file would be over the limit.
func (f *FlagFile) Put(name string, definition jsontext.Value) error {
	f.total -= f.sizes[name]

	size := int64(len(name)+len(definition)) + memberOverhead

	f.flags[name], f.sizes[name] = definition, size
	f.total += size

	if f.total > f.limit {
		return objectstore.ErrTooLarge
	}

	return nil
}

// Marshal writes the flag file.
func (f *FlagFile) Marshal() ([]byte, error) {
	body, err := json.Marshal(f.flags, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal the flag file: %w", err)
	}

	return body, nil
}

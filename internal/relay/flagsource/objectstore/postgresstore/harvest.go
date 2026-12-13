package postgresstore

import (
	"bytes"
	"encoding/json/jsontext"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// memberOverhead is what a member adds to the file besides its name and definition: the two quotes of the name and
// the colon.
const memberOverhead = 3

// harvest is what one read collected: the items for the delta set and what was left out of them. The rows are read as
// GO Feature Flag reads them: the name column names the flag and the config column holds its definition.
type harvest struct {
	// index is the position in items of the item of a flag name, so that rows of one name are resolved at once.
	index map[string]int
	// sizes are the bytes each readable item adds to the file, against the size limit.
	sizes map[string]int64
	items []deltaset.Item
	// count, now and counted are the answer of the snapshot: the rows that count as items, the clock of the server in UTC
	// milliseconds, and whether the statement gave them.
	count int
	// distinct is the number of distinct flag names as the statement counted them (count is adjusted by [agree]).
	distinct int
	// named is the number of rows with a flag name in the file, as the statement counted them: more than distinct means
	// that a flag name has several rows.
	named int
	now   int64
	// notFlag counts the rows without a name; replaced counts the rows that another row of the same flag name replaced.
	notFlag  int
	replaced int
	size     int64
	counted  bool
	// standby is the answer of the server to pg_is_in_recovery() in the same statement.
	standby bool
}

func newHarvest() *harvest {
	return &harvest{index: map[string]int{}, sizes: map[string]int64{}}
}

// row is one row of an answer: the name (nil for NULL), the config (nil for NULL), the update time in UTC
// milliseconds (zero when the table has none) and whether the config is over the limit of the read.
type row struct {
	name    *string
	config  []byte
	updated int64
	over    bool
}

// add takes one row. A row whose config is no JSON object is an unreadable item: the set keeps the definition it holds
// for the flag. Rows of one flag name are resolved by the content: the definition that sorts last is the one that is
// used. It fails with [objectstore.ErrTooLarge] as soon as the file would be over the limit, so that the store never
// holds much more than the limit.
func (h *harvest) add(one row, limit int64) error {
	if one.name == nil {
		h.notFlag++

		return nil
	}

	if one.over {
		return objectstore.ErrTooLarge
	}

	name := *one.name

	definition, isObject := canonicalObject(one.config)
	if !isObject {
		if _, again := h.index[name]; !again {
			h.index[name] = len(h.items)
			h.items = append(h.items, deltaset.Item{Key: name, Updated: one.updated, Unreadable: true})
		}

		return nil
	}

	item := deltaset.Item{Key: name, Definition: definition, Updated: one.updated}

	pos, again := h.index[name]
	if !again {
		h.index[name] = len(h.items)
		h.items = append(h.items, item)

		return h.grow(name, int64(len(name)+len(definition))+memberOverhead, limit)
	}

	old := h.items[pos]
	if !old.Unreadable {
		h.replaced++

		if bytes.Compare(old.Definition, definition) >= 0 {
			return nil
		}
	}

	h.items[pos] = item

	return h.grow(name, int64(len(name)+len(definition))+memberOverhead, limit)
}

// grow accounts for the size of the member of a name, giving back the size of the member it replaces.
func (h *harvest) grow(name string, size, limit int64) error {
	h.size += size - h.sizes[name]
	h.sizes[name] = size

	if h.size > limit {
		return objectstore.ErrTooLarge
	}

	return nil
}

// canonicalObject is the JSON object of config in the canonical form of RFC 8785, so that the same rows give the same
// bytes whatever the order the members were written in, and false for a config that is no JSON object (or NULL).
func canonicalObject(config []byte) (jsontext.Value, bool) {
	definition := jsontext.Value(bytes.Clone(config))
	if definition.Kind() != '{' {
		return nil, false
	}

	err := definition.Canonicalize()

	return definition, err == nil
}

// readOf is the read of the set that a harvest makes. Without a statement that counts (the table has no update time)
// the number of items read is the count: every pass is a full read there, so the count is never compared. The statement
// that counts also asks pg_is_in_recovery(), so a read of it is [deltaset.Primary] unless the server is a standby; the
// plain statement does not ask and its read may lag (it has no update times to be older by).
func (h *harvest) readOf() deltaset.Read {
	if !h.counted {
		return deltaset.Read{Items: h.items, Count: len(h.items), HasCount: true}
	}

	read := deltaset.Read{Items: h.items, Count: h.count, HasCount: true, StoreNow: h.now, HasStoreNow: true}
	if !h.standby {
		read.Authority = deltaset.Primary
	}

	return read
}

// duplicated tells that a flag name has several rows in the file, as the statement counted them.
func (h *harvest) duplicated() bool { return h.counted && h.named > h.distinct }

// unstamped tells that a readable row of the read has no usable update time (NULL or infinity): a delta cannot tell it
// from the row held, so the whole file is read.
func (h *harvest) unstamped() bool {
	for _, item := range h.items {
		if !item.Unreadable && item.Updated <= 0 {
			return true
		}
	}

	return false
}

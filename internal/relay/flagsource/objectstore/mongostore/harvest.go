package mongostore

import (
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// memberOverhead is what a member adds to the file besides its name and definition: the two quotes of the name and
// the colon.
const memberOverhead = 3

// harvest is what one read collected: the items for the delta set and what was left out of them.
type harvest struct {
	// index is the position in items of the item of a flag name, so that documents of one name are resolved at once.
	index map[string]int
	// sizes are the bytes each readable item adds to the file, against the size limit.
	sizes map[string]int64
	items []deltaset.Item
	// count, now and counted are the answer of the snapshot: the flag names the collection holds, the clock of the
	// server in UTC milliseconds, and whether the statement gave them.
	count int
	now   int64
	// notFlag counts the documents left out of the file; replaced counts the documents that another of the same flag
	// name replaced.
	notFlag  int
	replaced int
	// documents counts every document read, flags or not.
	documents int
	// stamped and bare count the documents with a flag name that have, and have not, a Date updatedAt (in a
	// collection that opted in).
	stamped int
	bare    int
	size    int64
	counted bool
	hasNow  bool
	strip   bool
	// answered is true when the delta statement gave its count document; names, docs and unstamped are its three
	// numbers: the distinct flag names, the documents with a string flag, and those of them without a Date updatedAt.
	answered  bool
	names     int
	docs      int
	unstamped int
}

// named is the number of documents with a string flag field that the read saw.
func (h *harvest) named() int { return h.stamped + h.bare }

// duplicated tells that two documents of a full read have one flag name.
func (h *harvest) duplicated() bool { return h.named() > len(h.items) }

// newHarvest starts a read. strip is true for a collection that opted in: a Date updatedAt is then its update time and
// no part of the definition.
func newHarvest(strip bool) *harvest {
	return &harvest{index: map[string]int{}, sizes: map[string]int64{}, strip: strip}
}

// add takes one document, as GO Feature Flag reads it: the flag field names the flag and is removed, the other fields
// are the definition. A document without a flag field, or with one that is no string, is left out and counted; so is a
// document that JSON cannot hold, which is also an unreadable item (the set keeps the definition it holds for the
// flag). A name that is read again takes the later document. It fails with [objectstore.ErrTooLarge] as soon as the
// file would be over the limit, so that the store never holds much more than the limit.
func (h *harvest) add(raw bson.Raw, limit int64) error {
	h.documents++

	doc := parseDocument(raw, h.strip)

	if !doc.named {
		h.notFlag++

		return nil
	}

	if doc.stamped {
		h.stamped++
	} else {
		h.bare++
	}

	if !doc.readable {
		h.notFlag++

		if _, again := h.index[doc.name]; !again {
			h.index[doc.name] = len(h.items)
			h.items = append(h.items, deltaset.Item{Key: doc.name, Updated: doc.updated, Unreadable: true})
		}

		return nil
	}

	item := deltaset.Item{Key: doc.name, Definition: doc.definition, Updated: doc.updated}
	size := int64(len(doc.name)+len(doc.definition)) + memberOverhead

	pos, again := h.index[doc.name]
	if !again {
		h.index[doc.name] = len(h.items)
		h.items = append(h.items, item)

		return h.grow(doc.name, size, limit)
	}

	if !h.items[pos].Unreadable {
		h.replaced++
	}

	h.items[pos] = item

	return h.grow(doc.name, size, limit)
}

// grow accounts for the size of the member of a name, giving back the size of the member it replaces.
func (h *harvest) grow(name string, size, limit int64) error {
	h.size += size - h.sizes[name]
	h.sizes[name] = size

	if h.size > limit {
		return fmt.Errorf("mongodb flag file: %w", objectstore.ErrTooLarge)
	}

	return nil
}

// readOf is the read of the set that a harvest makes. Without a statement that counts (a full read) the number of
// flag names read is the count: a full read is authoritative, so its count is never compared. Every read is [deltaset.Primary]: the
// client reads the primary only (the read preference is forced to primary, and a direct connection to a secondary is refused
// before the pass), at no cost of a round trip.
func (h *harvest) readOf() deltaset.Read {
	read := deltaset.Read{Items: h.items, Count: len(h.items), HasCount: true, Authority: deltaset.Primary}

	if h.counted {
		read.Count = h.count
	}

	if h.hasNow {
		read.StoreNow, read.HasStoreNow = h.now, true
	}

	return read
}

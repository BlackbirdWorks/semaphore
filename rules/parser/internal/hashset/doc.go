// Package hashset holds the compact hash sets that the rules compiler uses for the long lists of an "in" term.
//
// Both sets use open addressing with linear probing over a power of two table holding uint32 element indexes
// (index+1, so 0 means empty). The table is sized to between 1.5 and 3 slots per element (load factor 1/3 to 2/3),
// which keeps probe chains short while costing only 4-8 bytes per element.
//
// uint32 offsets and indexes are safe because the constructors refuse to build a set when the element count or the
// total string bytes would not fit in a uint32; the caller then keeps the plain linear-scan list.
package hashset

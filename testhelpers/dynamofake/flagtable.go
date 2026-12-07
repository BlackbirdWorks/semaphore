package dynamofake

import (
	"fmt"
	"strconv"
)

// CreateFlagTable creates the single table of the flag store with the layout of the relay: the keys pk and sk (both S)
// and the index changed on pk and upd (N) that projects the keys only. An existing table of the name is replaced.
func (s *Server) CreateFlagTable(name string) {
	s.CreateTable(name, &Schema{
		HashKey: "pk", HashType: TypeS, RangeKey: "sk", RangeType: TypeS,
		Indexes: []Index{{
			Name: "changed", HashKey: "pk", HashType: TypeS, RangeKey: "upd", RangeType: TypeN, KeysOnly: true,
		}},
	})
}

// PutFlag writes the item of a flag of a file of the flag table: definition is the JSON of the attributes of the
// definition in the typed form of the service (`{"variations":{"M":{}}}`), updated the update time in milliseconds.
func (s *Server) PutFlag(table, file, flag, definition string, updated int64) error {
	return s.Put(table, fmt.Sprintf(`{"pk":{"S":%q},"sk":{"S":%q},"flag":{"S":%q},"def":{"M":%s},"upd":{"N":%q}}`,
		"v1#"+file, "flag#"+flag, flag, definition, strconv.FormatInt(updated, 10)))
}

// PutTombstone writes the tombstone of a flag of a file of the flag table, with the update time in milliseconds.
func (s *Server) PutTombstone(table, file, flag string, updated int64) error {
	return s.Put(table, fmt.Sprintf(`{"pk":{"S":%q},"sk":{"S":%q},"flag":{"S":%q},"del":{"BOOL":true},"upd":{"N":%q}}`,
		"v1#"+file, "flag#"+flag, flag, strconv.FormatInt(updated, 10)))
}

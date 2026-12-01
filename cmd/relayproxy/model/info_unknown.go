package model

// UnknownFieldsInfo reports unknown fields noticed when decoding flag files and segments files of one kind.
type UnknownFieldsInfo struct {
	// Kind is the document kind ("flags", "segments").
	Kind string `json:"kind"`
	// Fields lists the first field paths (bounded, sorted), never field values.
	Fields []string `json:"fields,omitempty"`
	// Count is the total number of unknown fields across documents of this kind.
	Count int `json:"count"`
}

package flagruntime

import (
	"sync"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

// DecodedFlags are flags of an object that the validation of its text decoded already, by flag name, handed to the
// builder with [Object.Tree] so that a flag is decoded from the nodes once and not once more by the build. They are
// the decode of the very tree that the object carries: the builder uses them only when it claims that tree
// ([flagspec.FlagsTree.Take]), and a flag that is not in the set is decoded by the builder as it always was. The
// validation reads them and keeps no reference once it handed them over. The first build that uses them lets go of the
// set, so that they live no longer than that build.
//
// A TOML flags object has no tree: its validation hands the decode of the whole file, and the first build that
// reads the object takes it (see [DecodedFlags.take]); any other build decodes the bytes.
type DecodedFlags struct {
	flags map[string]dto.DTO
	mu    sync.Mutex
}

// NewDecodedFlags wraps the decoded flags of the validation. The caller gives the map up and reads it no more.
func NewDecodedFlags(flags map[string]dto.DTO) *DecodedFlags {
	return &DecodedFlags{flags: flags}
}

// take lets go of the set and gives its flags, nil when there is none.
func (d *DecodedFlags) take() map[string]dto.DTO {
	if d == nil {
		return nil
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	flags := d.flags
	d.flags = nil

	return flags
}

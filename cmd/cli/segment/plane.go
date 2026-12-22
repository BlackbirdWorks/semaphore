package segment

import (
	"errors"
)

// ErrNoSegmentsFile is returned when --segments is not given: the definitions of the segments are in a file.
var ErrNoSegmentsFile = errors.New("give --segments, the file that holds the segments definitions")

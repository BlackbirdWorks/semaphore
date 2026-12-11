package sample

import "time"

const first = iota + 5

// Mode is a number of the iota block below.
type Mode int

const (
	Off Mode = first + iota
	On
	Auto
)

const (
	base         = 1 << 10
	Limit2       = base - 24
	Name         = "v" + "1"
	Timeout      = 3 * time.Second
	Pair, Triple = 2, 3
)

//go:build docker

package s3store_test

// The keys and bodies the docker tests of the store use.
const (
	flagsFolder = "flags/"
	flagsTop    = "top.yaml"
	flagsA      = "flags/a.yaml"
	flagsB      = "flags/b.yaml"
	flagsC      = "flags/sub/c.yaml"
	flagsD      = "flags/sub/deep/d.yaml"
)

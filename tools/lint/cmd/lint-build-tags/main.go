// Command lint-build-tags reads the Go files named on the command line and fails when a //go:build line uses a
// custom tag that is not in the list of known tags (the -known flag, comma separated).
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/blackbirdworks/semaphore/tools/lint/buildtags"
)

func main() {
	known := flag.String("known", "", "comma separated custom tags that task lint covers")
	flag.Parse()
	covered := map[string]bool{}
	for _, tag := range strings.FieldsFunc(*known, func(r rune) bool { return r == ',' || r == ' ' }) {
		covered[tag] = true
	}
	failed := false
	for _, file := range flag.Args() {
		src, err := os.ReadFile(file)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", file, err)
			failed = true
			continue
		}
		tags, err := buildtags.Custom(src)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: bad //go:build line: %v\n", file, err)
			failed = true
			continue
		}
		for _, tag := range tags {
			if !covered[tag] {
				fmt.Fprintf(
					os.Stderr,
					"%s: build tag '%s' is not in GO_TAG_SETS (Taskfile.yml): its files are not linted\n",
					file,
					tag,
				)
				failed = true
			}
		}
	}
	if failed {
		os.Exit(1)
	}
}

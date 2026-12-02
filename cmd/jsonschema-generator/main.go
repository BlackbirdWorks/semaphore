package main

import (
	"os"

	"github.com/blackbirdworks/semaphore/cmd/jsonschema-generator/schemagen"
)

func main() {
	os.Exit(schemagen.Main(os.Args[1:], os.Stdout, os.Stderr))
}

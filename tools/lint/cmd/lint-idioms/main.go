// Command lint-idioms runs the repository idiom analyzers as a go vet -vettool binary.
package main

import (
	"golang.org/x/tools/go/analysis/multichecker"

	"github.com/blackbirdworks/semaphore/tools/lint/idioms"
)

func main() {
	multichecker.Main(idioms.Analyzers()...)
}

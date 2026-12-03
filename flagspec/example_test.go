package flagspec_test

import (
	"fmt"

	"github.com/blackbirdworks/semaphore/flagspec"
)

func ExampleUnmarshal() {
	doc := []byte("apiVersion: semaphore/v1\nkind: Manifest\nchannel: prod\ngeneration: 3\nfuture: true\nobjects: []\n")

	parsed, info, err := flagspec.Unmarshal(doc)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println(parsed.Channel, parsed.Generation, info.UnknownFields)
	// Output: prod 3 [future]
}

func ExampleUnmarshal_unsupportedVersion() {
	_, _, err := flagspec.Unmarshal([]byte("apiVersion: semaphore/v2\nkind: Manifest\n"))
	fmt.Println(err)
	// Output: controlplane: unsupported apiVersion: got "semaphore/v2", supported "semaphore/v1"
}

func ExampleValidate_withMaxObjects() {
	doc := &flagspec.Document{Channel: "prod", Generation: 1}
	fmt.Println(flagspec.Validate(doc, flagspec.WithMaxObjects(10)))
	// Output: <nil>
}

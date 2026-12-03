package flagspec_test

import (
	"fmt"

	"github.com/blackbirdworks/semaphore/flagspec"
)

func ExampleUnmarshalManifest() {
	doc := []byte("apiVersion: semaphore/v1\nkind: Manifest\nchannel: prod\ngeneration: 3\nfuture: true\nobjects: []\n")

	manifest, info, err := flagspec.UnmarshalManifest(doc)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println(manifest.Channel, manifest.Generation, info.UnknownFields)
	// Output: prod 3 [future]
}

func ExampleUnmarshalManifest_unsupportedVersion() {
	_, _, err := flagspec.UnmarshalManifest([]byte("apiVersion: semaphore/v2\nkind: Manifest\n"))
	fmt.Println(err)
	// Output: controlplane: unsupported apiVersion: got "semaphore/v2", supported "semaphore/v1"
}

func ExampleValidateManifest_withMaxObjects() {
	manifest := &flagspec.Manifest{Channel: "prod", Generation: 1}
	fmt.Println(flagspec.ValidateManifest(manifest, flagspec.WithMaxObjects(10)))
	// Output: <nil>
}

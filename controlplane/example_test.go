package controlplane_test

import (
	"fmt"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// A flag file written by a Go program: validate the flags as the relay does, marshal them, and read them back.
func Example() {
	flags := controlplane.Flags{"new-cart": {
		Variations:  map[string]any{"enabled": true, "disabled": false},
		DefaultRule: &controlplane.Rule{Variation: new("disabled")},
		Targeting: []controlplane.Rule{
			{Name: new("pilot"), Query: new(`plan eq "pilot"`), Variation: new("enabled")},
		},
	}}

	err := controlplane.ValidateFlags(flags)
	if err != nil {
		fmt.Println(err)

		return
	}

	body, err := controlplane.MarshalFlags(flags)
	if err != nil {
		fmt.Println(err)

		return
	}

	// Write body to the flag file that a flag set file names, for example flags/cart.yaml.
	back, _, err := controlplane.UnmarshalFlags(body, controlplane.FormatYAML)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println(len(back), "flag:", back["new-cart"].Variations["enabled"])
	// Output:
	// 1 flag: true
}

func ExampleUnmarshalManifest() {
	doc := []byte("apiVersion: semaphore/v1\nkind: Manifest\nchannel: prod\ngeneration: 3\nfuture: true\nobjects: []\n")

	manifest, info, err := controlplane.UnmarshalManifest(doc)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println(manifest.Channel, manifest.Generation, info.UnknownFields)
	// Output: prod 3 [future]
}

func ExampleUnmarshalManifest_unsupportedVersion() {
	_, _, err := controlplane.UnmarshalManifest([]byte("apiVersion: semaphore/v2\nkind: Manifest\n"))
	fmt.Println(err)
	// Output: controlplane: unsupported apiVersion: got "semaphore/v2", supported "semaphore/v1"
}

func ExampleValidateManifest_withMaxObjects() {
	manifest := &controlplane.Manifest{Channel: "prod", Generation: 1}
	fmt.Println(controlplane.ValidateManifest(manifest, controlplane.WithMaxObjects(10)))
	// Output: <nil>
}

func ExampleVerifyChecksum() {
	sum := controlplane.ChecksumOf([]byte("hello"))
	fmt.Println(controlplane.VerifyChecksum([]byte("hello"), sum))
	fmt.Println(controlplane.VerifyChecksum([]byte("hellO"), sum) != nil)
	// Output:
	// <nil>
	// true
}

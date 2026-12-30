package ofrepconformance_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// composeImages reads ../compose.yaml, which holds the pins of the provider images: service name to image reference.
func composeImages(t *testing.T) map[string]string {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join("..", "compose.yaml"))
	require.NoError(t, err)

	type service struct {
		Image string `yaml:"image"`
	}

	var file struct {
		Services map[string]service `yaml:"services"`
	}

	require.NoError(t, yaml.Unmarshal(raw, &file))
	require.NotEmpty(t, file.Services)

	images := make(map[string]string, len(file.Services))
	for name, svc := range file.Services {
		images[name] = svc.Image
	}

	return images
}

// checkedImages are the digests of the images of ../compose.yaml whose client versions the constants below were read
// from: a pin that moves fails TestCompatibilityVersionsMatchTheImagePins until the versions are looked at.
func checkedImages() map[string]string {
	return map[string]string{
		"go":               "sha256:5630ce60db463f28f7f0d9550cd6e9d9a91c03a1187d2bd6a0e500cb52bd0a2d",
		"python":           "sha256:d5fd75699742000c0758208ea35d2588729158951a4e7dbae4b49dd3220bccf2",
		"js-server":        "sha256:1218c44bd0aeeccd8da1d5db3cbbf10c4a17298ba7687e064d75343e7ae6346f",
		"js-web":           "sha256:f98ac3b2d436a8d2af19e7e9940ea2f7e1f79dd768d587d42c8e042ef9bb389b",
		"js-goff":          "sha256:502b65e24f40da063e596de19016d0d52754838a16e84f8a72517ec353315d98",
		"java":             "sha256:e3ca8a8f85e2190127e250c8c7337515a3f7fe7df9471f07ffcac3225de1cc76",
		"dotnet":           "sha256:fe88a0ec2da7c211e2a5a5241725ee74bcbf3c2da54dbf3edbffda4a26f6b953",
		"dotnet-goff":      "sha256:e0fe564993240ffcfb8c795249f6e9572603d95efab964952497965a7fcd39ac",
		"dotnet-inprocess": "sha256:1897c736153bb07b790f72d54314aee148ae681a521e59ae5c06ad41d0d61940",
	}
}

func TestCompatibilityVersionsMatchTheImagePins(t *testing.T) {
	t.Parallel()

	pins := make(map[string]string)

	for name, ref := range composeImages(t) {
		_, digest, found := strings.Cut(ref, "@")
		require.True(t, found, "%s: %s is not pinned by digest", name, ref)

		pins[name] = digest
	}

	assert.Equal(t, checkedImages(), pins, "an image pin moved: check the client versions of this file and of the "+
		"compatibility table against the new image, then update checkedImages")
}

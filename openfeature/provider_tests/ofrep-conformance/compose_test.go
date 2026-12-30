package ofrepconformance_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// composeImages reads ../compose.yaml, which holds the pins of the images of TestProviderImages: service name to
// image reference.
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

// An image is named by its release and by its digest, so that the pin says what it is and cannot move.
func TestProviderImagesArePinned(t *testing.T) {
	t.Parallel()

	driver := regexp.MustCompile(`^ghcr\.io/blackbirdworks/ofrep-providers/[a-z]+:v\d+\.\d+\.\d+@sha256:[0-9a-f]{64}$`)
	other := regexp.MustCompile(`^docker\.io/[a-z/]+:[0-9a-z.-]+@sha256:[0-9a-f]{64}$`)

	for name, ref := range composeImages(t) {
		pin := driver
		if name == "valkey" {
			pin = other
		}

		assert.Regexp(t, pin, ref, "%s is not pinned by release tag and digest", name)
	}
}

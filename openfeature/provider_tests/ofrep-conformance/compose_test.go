package ofrepconformance_test

import (
	"os"
	"path/filepath"
	"testing"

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

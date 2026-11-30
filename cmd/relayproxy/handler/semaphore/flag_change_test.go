package semaphore_test

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ffclient "github.com/blackbirdworks/semaphore"
	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	configFlagsYaml = "/config_flags.yaml"
	flagChangePath  = "/flag_change/"

	// flagSetName is the name of the flag set of the named mode.
	flagSetName = "flag-change"
)

// writeFlagFile writes the file of the flags atomically (temporary file in the same directory, then rename), so that
// a refresh never reads a truncated or half written file.
func writeFlagFile(t *testing.T, path string, content []byte) {
	t.Helper()

	tmp := path + ".tmp"
	require.NoError(t, os.WriteFile(tmp, content, 0o600))
	require.NoError(t, os.Rename(tmp, path))
}

// newFlagChangeFixture serves the flag file of the test through a flag set that never polls (the polling interval of
// the fixtures is an hour): the test decides when the file is read again, with ForceRefresh.
func newFlagChangeFixture(t *testing.T, named bool, path string) (*mock.FlagSets, *controller.FlagChangeInput) {
	t.Helper()

	cfg := mock.FileConfig(path)

	if named {
		sets := mock.NewNamed(t, mock.Named{
			Name:    flagSetName,
			APIKeys: []string{fixtures.PlaceholderTest},
			Config:  cfg,
		})

		return sets, &controller.FlagChangeInput{Request: controller.NewRequest(fixtures.PlaceholderTest, "")}
	}

	return mock.NewDefault(t, &cfg), &controller.FlagChangeInput{Request: controller.NewRequest("", "")}
}

// clientOf is the engine client of the flag set of the fixture.
func clientOf(t *testing.T, sets *mock.FlagSets, named bool) *ffclient.GoFeatureFlag {
	t.Helper()

	name := stringsx.DefaultFlagSetName
	if named {
		name = flagSetName
	}

	client := sets.Client(name)
	require.NotNil(t, client)

	return client
}

func TestPIFlagChange_WithConfigChange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantFile      string
		wantAfterFile string
		named         bool
	}{
		{
			name:          fixtures.DefaultMode,
			wantFile:      "flag_change_with_config_change.json",
			wantAfterFile: "flag_change_after_config_change.json",
		},
		{
			name:          fixtures.FlagsetMode,
			named:         true,
			wantFile:      "flag_change_with_config_change.json",
			wantAfterFile: "flag_change_after_config_change.json",
		},
	}

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "flags.yaml")

			content, err := os.ReadFile(testdataDir + configFlagsYaml)
			require.NoError(t, err)
			writeFlagFile(t, path, content)

			sets, input := newFlagChangeFixture(t, tt.named, path)
			ctrl := controller.NewAPIFlagChange(sets, &metric.Metrics{})

			want, err := os.ReadFile(testdataDir + flagChangePath + tt.wantFile)
			require.NoError(t, err)

			out, handlerErr := ctrl.Handle(t.Context(), input)
			require.NoError(t, handlerErr)
			assert.JSONEq(t, string(want), jsonOf(t, out.Body))

			content, err = os.ReadFile(testdataDir + "/config_flags_v2.yaml")
			require.NoError(t, err)
			writeFlagFile(t, path, content)

			// the refresh reads the new file now: no poller, no waiting
			require.True(t, clientOf(t, sets, tt.named).ForceRefresh())

			wantAfter, err := os.ReadFile(testdataDir + flagChangePath + tt.wantAfterFile)
			require.NoError(t, err)

			out, handlerErr = ctrl.Handle(t.Context(), input)
			require.NoError(t, handlerErr)
			assert.JSONEq(t, string(wantAfter), jsonOf(t, out.Body))
		})
	}
}

func TestPIFlagChange_WithoutConfigChange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantFile string
		named    bool
	}{
		{name: fixtures.DefaultMode, wantFile: "flag_change_without_config_change.json"},
		{name: fixtures.FlagsetMode, named: true, wantFile: "flag_change_without_config_change.json"},
	}

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "flags.yaml")

			content, err := os.ReadFile(testdataDir + configFlagsYaml)
			require.NoError(t, err)
			writeFlagFile(t, path, content)

			sets, input := newFlagChangeFixture(t, tt.named, path)
			ctrl := controller.NewAPIFlagChange(sets, &metric.Metrics{})

			want, err := os.ReadFile(testdataDir + flagChangePath + tt.wantFile)
			require.NoError(t, err)

			out, handlerErr := ctrl.Handle(t.Context(), input)
			require.NoError(t, handlerErr)
			assert.JSONEq(t, string(want), jsonOf(t, out.Body))

			// a refresh of the unchanged file answers the same
			require.True(t, clientOf(t, sets, tt.named).ForceRefresh())

			out, handlerErr = ctrl.Handle(t.Context(), input)
			require.NoError(t, handlerErr)
			assert.JSONEq(t, string(want), jsonOf(t, out.Body))
		})
	}
}

// plainFlagSet is a flag set that keeps no hashes of its flags: only the methods of service.FlagSet are promoted.
type plainFlagSet struct{ service.FlagSet }

// The endpoint never computes the hashes itself: a flag set that keeps none fails the request.
func TestAPIFlagChange_FlagSetWithoutHashesFails(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "flags.yaml")

	content, err := os.ReadFile(testdataDir + configFlagsYaml)
	require.NoError(t, err)
	writeFlagFile(t, path, content)

	cfg := mock.FileConfig(path)
	sets := mock.NewDefault(t, &cfg).WithWrap(func(engine mock.Engine) service.FlagSet {
		return plainFlagSet{FlagSet: engine}
	})
	ctrl := controller.NewAPIFlagChange(sets, &metric.Metrics{})

	_, handlerErr := ctrl.Handle(t.Context(), &controller.FlagChangeInput{Request: controller.NewRequest("", "")})
	require.Error(t, handlerErr)

	httpErr := &helper.HTTPError{}
	require.ErrorAs(t, handlerErr, &httpErr)
	assert.Equal(t, http.StatusInternalServerError, httpErr.Code)
	assert.Equal(t, controller.ErrNoFlagChange.Error(), httpErr.Message)
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (plainFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}

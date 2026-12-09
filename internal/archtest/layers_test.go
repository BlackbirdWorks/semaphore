package archtest_test

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/archtest"
)

const (
	fixDomainFile  = "domain/domain.go"
	fixPortFile    = "port/port.go"
	fixAdapterA    = "adapter/a/a.go"
	fixAdapterB    = "adapter/b/b.go"
	fixSharedUnit  = "shared/s.go"
	fixPkgsFile    = "pkgs/x/x.go"
	fixCoreFile    = "core/core.go"
	fixTaggedFile  = "domain/tagged.go"
	fixTestFile    = "domain/domain_test.go"
	fixAdapterAPkg = "adapter/a"
	fixDomainPkg   = "domain"
	fixCorePkg     = "core"
	fixWrapPkg     = "pkgs/wrap"
	fixWrapFile    = "pkgs/wrap/wrap.go"
	keptReason     = "kept"
	fixTagged      = "tagged"
	notice         = ": a layer may import only the layers that the table lists for it. Move the code, or define " +
		"the interface on the importing side"
	adaptersNotice = ": adapters do not import each other. Put what they share in a shared package (pkgs/ when it " +
		"knows nothing of the application)"
)

// writeTree writes the files of a module called "fixture", in their directories.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module fixture\n\ngo 1.21\n"), 0o600))

	for name, content := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}

	return dir
}

// pkgSource is a package that imports the packages of the list.
func pkgSource(name string, imports ...string) string {
	var src strings.Builder

	_, _ = src.WriteString("package " + name + "\n")

	for _, path := range imports {
		_, _ = src.WriteString("\nimport _ \"fixture/" + path + "\"\n")
	}

	return src.String()
}

func fixtureSpec() *archtest.LayerSpec {
	return &archtest.LayerSpec{
		Allowed: map[archtest.Layer][]archtest.Layer{
			layerPkgs:    {},
			layerDomain:  {layerPkgs},
			layerPort:    {layerPkgs, layerDomain},
			layerCore:    {layerPkgs, layerDomain, layerPort},
			layerAdapter: {layerPkgs, layerDomain, layerPort, layerCore},
		},
		SameUnit: layerAdapter,
		Rules: []archtest.LayerRule{
			{Path: "pkgs/...", Layer: layerPkgs},
			{Path: fixDomainPkg, Layer: layerDomain},
			{Path: "port", Layer: layerPort},
			{Path: fixCorePkg, Layer: layerCore},
			{Path: "adapter/...", Layer: layerAdapter, PerChild: true},
			{Path: "shared/...", Layer: layerAdapter, Unit: "shared-unit"},
		},
	}
}

// taggedSource is a file of the domain behind a tag that imports an adapter.
func taggedSource() string {
	return "//go:build " + fixTagged + "\n\n" + pkgSource(fixDomainPkg, fixAdapterAPkg)
}

func TestCheckLayers(t *testing.T) {
	t.Parallel()

	clean := map[string]string{
		fixPkgsFile:   pkgSource("x"),
		fixDomainFile: pkgSource(fixDomainPkg),
		fixPortFile:   pkgSource("port", fixDomainPkg),
		fixCoreFile:   pkgSource(fixCorePkg, fixDomainPkg),
		fixAdapterA:   pkgSource("a", "pkgs/x"),
		fixAdapterB:   pkgSource("b", "pkgs/x"),
	}

	with := func(extra map[string]string) map[string]string {
		out := maps.Clone(clean)
		maps.Copy(out, extra)

		return out
	}

	tests := []struct {
		name   string
		files  map[string]string
		builds []archtest.Build
		allow  []archtest.AllowedImport
		want   []string
	}{
		{name: "imports that follow the direction are fine", files: clean},
		{
			name:  "an inner layer imports an adapter",
			files: with(map[string]string{fixDomainFile: pkgSource(fixDomainPkg, fixAdapterAPkg)}),
			want:  []string{"domain/domain.go:3: domain (domain) imports adapter/a (adapters)" + notice},
		},
		{
			name:  "a port imports the core",
			files: with(map[string]string{fixPortFile: pkgSource("port", fixCorePkg)}),
			want:  []string{"port/port.go:3: port (ports) imports core (core)" + notice},
		},
		{
			name:  "shared code imports the application",
			files: with(map[string]string{fixPkgsFile: pkgSource("x", fixDomainPkg)}),
			want:  []string{"pkgs/x/x.go:3: pkgs/x (pkgs) imports domain (domain)" + notice},
		},
		{
			name:  "an adapter imports another adapter",
			files: with(map[string]string{fixAdapterA: pkgSource("a", "adapter/b")}),
			want:  []string{"adapter/a/a.go:3: adapter/a (adapters) imports adapter/b (adapters)" + adaptersNotice},
		},
		{
			name: "the packages of one unit import each other",
			files: with(map[string]string{
				fixSharedUnit:        pkgSource("shared", "shared/inner"),
				"shared/inner/in.go": pkgSource("inner"),
			}),
		},
		{
			name:  "a package that no rule covers",
			files: with(map[string]string{"stray/stray.go": pkgSource("stray")}),
			want:  []string{"package stray is in no layer. Add it to the layer table of the archtest"},
		},
		{
			name:  "test files are not looked at",
			files: with(map[string]string{fixTestFile: pkgSource(fixDomainPkg, fixAdapterAPkg)}),
		},
		{
			name:  "a file behind a tag is not seen by a build without it",
			files: with(map[string]string{fixTaggedFile: taggedSource()}),
		},
		{
			name:   "a file behind a tag is seen by a build with it",
			files:  with(map[string]string{fixTaggedFile: taggedSource()}),
			builds: []archtest.Build{{}, {Tags: []string{fixTagged}}},
			want:   []string{"domain/tagged.go:5: domain (domain) imports adapter/a (adapters)" + notice},
		},
		{
			name:  "an import on the allow-list passes",
			files: with(map[string]string{fixDomainFile: pkgSource(fixDomainPkg, fixAdapterAPkg)}),
			allow: []archtest.AllowedImport{{From: fixDomainPkg, To: fixAdapterAPkg, Reason: keptReason}},
		},
		{
			name: "an import beyond the count is reported",
			files: with(map[string]string{
				fixDomainFile:    pkgSource(fixDomainPkg, fixAdapterAPkg),
				"domain/more.go": pkgSource(fixDomainPkg, fixAdapterAPkg),
			}),
			allow: []archtest.AllowedImport{{From: fixDomainPkg, To: fixAdapterAPkg, Reason: keptReason}},
			want: []string{
				"domain/more.go:3: domain (domain) imports adapter/a (adapters): one more than the allow-list says. " +
					"Do not raise the count: fix the import",
			},
		},
		{
			name:  "an entry for an import that is gone is stale",
			files: clean,
			allow: []archtest.AllowedImport{{From: fixDomainPkg, To: fixAdapterAPkg, Reason: keptReason}},
			want:  []string{"stale allow-list entry: domain does not import adapter/a any more. Remove the entry"},
		},
		{
			name:  "an entry with a count that is too high",
			files: with(map[string]string{fixDomainFile: pkgSource(fixDomainPkg, fixAdapterAPkg)}),
			allow: []archtest.AllowedImport{{From: fixDomainPkg, To: fixAdapterAPkg, Count: 2, Reason: keptReason}},
			want: []string{
				"allow-list entry too high: 1 file(s) of domain import adapter/a, the entry says 2. Lower the count",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builds := tt.builds
			if builds == nil {
				builds = []archtest.Build{{}}
			}

			findings, err := archtest.CheckLayers(t.Context(), writeTree(t, tt.files), builds, fixtureSpec(), tt.allow)
			require.NoError(t, err)

			got := make([]string, 0, len(findings))
			for _, finding := range findings {
				got = append(got, finding.String())
			}

			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

func TestCheckLayers_LoadError(t *testing.T) {
	t.Parallel()

	dir := writeTree(t, map[string]string{"broken/b.go": "package broken\n\nimport (\n"})

	_, err := archtest.CheckLayers(t.Context(), dir, []archtest.Build{{}}, fixtureSpec(), nil)

	require.ErrorIs(t, err, archtest.ErrLoad)
}

// testedSpec is the fixture spec that also reads the test files of the domain, which may use the doubles of the
// testsupport layer.
func testedSpec() *archtest.LayerSpec {
	spec := fixtureSpec()
	spec.Allowed[layerTestSupport] = []archtest.Layer{layerPkgs, layerDomain, layerPort, layerCore, layerAdapter}
	spec.Rules = append([]archtest.LayerRule{{Path: "doubles", Layer: layerTestSupport}}, spec.Rules...)
	spec.TestLayers = []archtest.Layer{layerDomain}
	spec.TestSupport = layerTestSupport

	return spec
}

func TestCheckLayers_TestFilesOfTheInnerLayers(t *testing.T) {
	t.Parallel()

	base := map[string]string{
		fixPkgsFile:       pkgSource("x"),
		fixDomainFile:     pkgSource(fixDomainPkg),
		fixAdapterA:       pkgSource("a", "pkgs/x"),
		"doubles/d.go":    pkgSource("doubles", fixDomainPkg),
		"core/core.go":    pkgSource(fixCorePkg, fixDomainPkg),
		"port/port.go":    pkgSource("port", fixDomainPkg),
		"adapter/b/b.go":  pkgSource("b", "pkgs/x"),
		"domain/other.go": pkgSource(fixDomainPkg),
	}

	tests := []struct {
		name  string
		extra map[string]string
		want  []string
	}{
		{name: "no test file", extra: nil},
		{
			name:  "a test of the domain uses a double and a shared package",
			extra: map[string]string{fixTestFile: pkgSource(fixDomainPkg, "doubles", "pkgs/x")},
		},
		{
			name:  "a test of the domain imports an adapter",
			extra: map[string]string{fixTestFile: pkgSource(fixDomainPkg, fixAdapterAPkg)},
			want:  []string{"domain/domain_test.go:3: domain (domain) imports adapter/a (adapters)" + notice},
		},
		{
			name:  "an external test of the domain imports the core",
			extra: map[string]string{"domain/ext_test.go": pkgSource("domain_test", fixCorePkg)},
			want:  []string{"domain/ext_test.go:3: domain (domain) imports core (core)" + notice},
		},
		{
			name:  "a test of an adapter is not looked at",
			extra: map[string]string{"adapter/a/a_test.go": pkgSource("a", "adapter/b", fixCorePkg)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			files := maps.Clone(base)
			maps.Copy(files, tt.extra)

			findings, err := archtest.CheckLayers(
				t.Context(), writeTree(t, files), []archtest.Build{{}}, testedSpec(), nil)
			require.NoError(t, err)

			got := make([]string, 0, len(findings))
			for _, finding := range findings {
				got = append(got, finding.String())
			}

			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

// sdkTree is a module whose packages may import the client library example.com/sdk, a module of its own that the
// fixture requires.
func sdkTree(extra map[string]string) map[string]string {
	files := map[string]string{
		"go.mod": "module fixture\n\ngo 1.21\n\nrequire example.com/sdk v0.0.0\n\n" +
			"replace example.com/sdk => ./sdkmod\n",
		"sdkmod/go.mod":   "module example.com/sdk\n\ngo 1.21\n",
		"sdkmod/sdk.go":   "package sdk\n",
		"sdkmod/v2/v2.go": "package v2\n",
		fixPkgsFile:       pkgSource("x"),
		fixWrapFile:       pkgSource("wrap"),
		fixDomainFile:     pkgSource(fixDomainPkg),
		fixPortFile:       pkgSource("port", fixDomainPkg),
		fixCoreFile:       pkgSource(fixCorePkg, fixDomainPkg),
		fixAdapterA:       pkgSource("a", "pkgs/x"),
	}

	maps.Copy(files, extra)

	return files
}

// sdkSource is a package that imports the client libraries of the list.
func sdkSource(name string, imports ...string) string {
	var src strings.Builder

	_, _ = src.WriteString("package " + name + "\n")

	for _, path := range imports {
		_, _ = src.WriteString("\nimport _ \"" + path + "\"\n")
	}

	return src.String()
}

func TestCheckLayers_SDK(t *testing.T) {
	t.Parallel()

	const sdk = "example.com/sdk"

	const forbidden = ": only an adapter names a cloud, database or queue client. Move the code into an adapter " +
		"package and define the interface on the importing side"

	tests := []struct {
		name  string
		extra map[string]string
		allow []archtest.AllowedImport
		want  []string
	}{
		{name: "no package imports a client", extra: nil},
		{
			name:  "an adapter may import a client",
			extra: map[string]string{fixAdapterA: sdkSource("a", sdk)},
		},
		{
			name:  "the core imports a client",
			extra: map[string]string{fixCoreFile: sdkSource(fixCorePkg, sdk)},
			want:  []string{"core/core.go:3: core (core) imports the client library example.com/sdk" + forbidden},
		},
		{
			name:  "a package below the client counts",
			extra: map[string]string{fixPortFile: sdkSource("port", sdk+"/v2")},
			want:  []string{"port/port.go:3: port (ports) imports the client library example.com/sdk/v2" + forbidden},
		},
		{
			name:  "the domain imports a client",
			extra: map[string]string{fixDomainFile: sdkSource(fixDomainPkg, sdk)},
			want: []string{
				"domain/domain.go:3: domain (domain) imports the client library example.com/sdk" + forbidden,
			},
		},
		{
			name:  "a layer that is not listed may import a client",
			extra: map[string]string{fixPkgsFile: sdkSource("x", sdk)},
		},
		{
			name:  "the core imports a package of the module that carries a client",
			extra: map[string]string{fixCoreFile: pkgSource(fixCorePkg, fixDomainPkg, fixWrapPkg)},
			want: []string{
				"core/core.go:5: core (core) imports the package that carries a client library: " + fixWrapPkg + forbidden,
			},
		},
		{
			name:  "the domain imports a package of the module that carries a client",
			extra: map[string]string{fixDomainFile: pkgSource(fixDomainPkg, fixWrapPkg)},
			want: []string{
				"domain/domain.go:3: domain (domain) imports the package that carries a client library: " +
					fixWrapPkg + forbidden,
			},
		},
		{
			name:  "an adapter may import a package that carries a client",
			extra: map[string]string{fixAdapterA: pkgSource("a", fixWrapPkg)},
		},
		{
			name:  "a package that carries no client is no finding",
			extra: map[string]string{fixCoreFile: pkgSource(fixCorePkg, fixDomainPkg, "pkgs/x")},
		},
		{
			name:  "an allow-list entry lets the import through",
			extra: map[string]string{fixCoreFile: sdkSource(fixCorePkg, sdk)},
			allow: []archtest.AllowedImport{{From: fixCorePkg, To: sdk, Reason: keptReason}},
		},
		{
			name: "a second file past the count is reported",
			extra: map[string]string{
				fixCoreFile:    sdkSource(fixCorePkg, sdk),
				"core/more.go": sdkSource(fixCorePkg, sdk),
			},
			allow: []archtest.AllowedImport{{From: fixCorePkg, To: sdk, Reason: keptReason}},
			want: []string{
				"core/more.go:3: core (core) imports the client library example.com/sdk: one more than the " +
					"allow-list says. Do not raise the count: fix the import",
			},
		},
		{
			name:  "an entry whose import is gone is stale",
			allow: []archtest.AllowedImport{{From: fixCorePkg, To: sdk, Reason: keptReason}},
			want:  []string{"stale allow-list entry: core does not import example.com/sdk any more. Remove the entry"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			spec := fixtureSpec()
			spec.NoSDK = []archtest.Layer{layerDomain, layerPort, layerCore}
			spec.SDKModules = []string{sdk}
			spec.SDKPackages = []string{fixWrapPkg}

			findings, err := archtest.CheckLayers(
				t.Context(), writeTree(t, sdkTree(tt.extra)), []archtest.Build{{}}, spec, tt.allow,
			)
			require.NoError(t, err)

			got := make([]string, 0, len(findings))
			for _, finding := range findings {
				got = append(got, finding.String())
			}

			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

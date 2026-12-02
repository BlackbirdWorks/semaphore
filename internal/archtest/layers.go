package archtest

import (
	"context"
	"fmt"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Layer is the name of a layer of the architecture: a group of packages with one place in the import direction.
type Layer string

// LayerRule puts the packages under a path into a layer. The rules of a [LayerSpec] are tried in order and the first
// that matches a package decides, so a narrow rule goes before the wide one that holds it.
type LayerRule struct {
	// Path is the import path relative to the root of the module, with forward slashes. "a/b" matches that package
	// only, "a/b/..." matches it and every package below it, and "." is the package at the root.
	Path string
	// Layer is the layer of the packages that match.
	Layer Layer
	// Unit names the unit of every package that matches, for a family of packages that are one adapter together (the
	// HTTP side of the relay). Without it the unit is Path, or the child of Path with PerChild.
	Unit string
	// PerChild makes each child of Path its own unit (for "retriever/..." the units are "retriever/s3retrieverv2",
	// "retriever/httpretriever" and so on). Without it the packages that match are one unit.
	PerChild bool
}

// LayerSpec is the architecture as data: which package is in which layer, and which layer may import which.
type LayerSpec struct {
	// Allowed lists, for each layer, the layers that its packages may import. A layer may always import itself,
	// except the layer in SameUnit.
	Allowed map[Layer][]Layer
	// SameUnit is the layer whose packages may import a package of the same layer only inside the same unit: the
	// adapters never import each other.
	SameUnit Layer
	// TestLayers are the layers whose test files are read too: a test of such a layer may import only what the layer
	// may import, so a test of the innermost layers does not pull an outer one in. The test files of the other layers
	// are not read (they use the doubles and the tools of the testsupport layer).
	TestLayers []Layer
	// TestSupport is the layer of the doubles and the fixtures: a test file of a TestLayers layer may import it, and
	// the layers that its own layer may import, nothing else.
	TestSupport Layer
	// Rules put the packages into layers.
	Rules []LayerRule
	// NoSDK lists the layers whose non-test files may not import a package of SDKModules: the core never names a
	// cloud, database or queue client library, only an adapter does.
	NoSDK []Layer
	// SDKModules lists the import paths of the client libraries. An entry matches the package of that path and every
	// package below it ("github.com/redis/go-redis" matches "github.com/redis/go-redis/v9").
	SDKModules []string
	// SDKPackages lists packages of the module, relative to its root, that carry a client library of SDKModules for
	// the code that imports them (a helper that wraps an SDK type). A layer of NoSDK may not import them either.
	SDKPackages []string
}

// AllowedImport is one import that breaks the rule and is let through until it is fixed. An entry matches the files
// of the package From that import the package To, as many as Count says. The check fails when there are more (a new
// import slipped in) and when there are fewer (lower the count, or remove the entry when it is 0): the list only
// shrinks.
type AllowedImport struct {
	// From is the importing package, relative to the root of the module.
	From string
	// To is the imported package, relative to the root of the module; for an SDK import it is the full import path.
	To string
	// Reason is the one-line reason of the entry, and what removes it.
	Reason string
	// Count is the number of files of From that import To; 0 means 1.
	Count int
}

// want is the number of files that the entry allows.
func (a *AllowedImport) want() int {
	if a.Count <= 0 {
		return 1
	}

	return a.Count
}

// rootPath is the relative path of the package at the root of the module.
const rootPath = "."

// layerOf returns the layer and the unit of the package at a relative path; ok is false when no rule matches.
func (s *LayerSpec) layerOf(rel string) (Layer, string, bool) {
	for _, rule := range s.Rules {
		base, subtree := strings.CutSuffix(rule.Path, "/...")

		switch {
		case !subtree && rel != rule.Path:
			continue
		case subtree && rel != base && !strings.HasPrefix(rel, base+"/"):
			continue
		}

		if rule.Unit != "" {
			return rule.Layer, rule.Unit, true
		}

		if !rule.PerChild || rel == base {
			return rule.Layer, base, true
		}

		child, _, _ := strings.Cut(strings.TrimPrefix(rel, base+"/"), "/")

		return rule.Layer, base + "/" + child, true
	}

	return "", "", false
}

// permits tells whether a package of the layer from, in the unit fromUnit, may import one of the layer to.
func (s *LayerSpec) permits(from Layer, fromUnit string, to Layer, toUnit string) bool {
	if from == to {
		return from != s.SameUnit || fromUnit == toUnit
	}

	return slices.Contains(s.Allowed[from], to)
}

// permitsSite is permits for one import: a test file of a layer may also import the testsupport layer.
func (s *LayerSpec) permitsSite(site *importSite, from Layer, fromUnit string, to Layer, toUnit string) bool {
	return s.permits(from, fromUnit, to, toUnit) || (site.test && to == s.TestSupport)
}

// importSite is one import by a file of the module: of a package of the module, or (sdk) of a client library that
// the spec lists.
type importSite struct {
	from string
	to   string
	file string
	line int
	test bool
	sdk  bool
}

// isSDK tells whether an import path is a package of a client library of the spec.
func (s *LayerSpec) isSDK(importPath string) bool {
	return slices.ContainsFunc(s.SDKModules, func(module string) bool {
		return importPath == module || strings.HasPrefix(importPath, module+"/")
	})
}

// isSDKPackage tells whether a package of the module is one that carries a client library.
func (s *LayerSpec) isSDKPackage(rel string) bool { return slices.Contains(s.SDKPackages, rel) }

// forbidsSDK tells whether the layer may not import a client library.
func (s *LayerSpec) forbidsSDK(layer Layer) bool { return slices.Contains(s.NoSDK, layer) }

// CheckLayers reads the imports of the non-test files of the module in dir (and the test files of the layers of
// the spec's TestLayers), over the builds, and reports every import
// that the spec does not allow and the allow-list does not list: a package that no rule puts in a layer, an import that
// goes against the direction, and an entry of the allow-list that matches nothing (or fewer imports than it says).
// Only the import declarations are read, so the check costs one `go list` for each build.
func CheckLayers(
	ctx context.Context,
	dir string,
	builds []Build,
	spec *LayerSpec,
	allow []AllowedImport,
) ([]Finding, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLoad, err)
	}

	sites, packages, err := readImports(ctx, root, builds, spec)
	if err != nil {
		return nil, err
	}

	var out []Finding

	for _, rel := range slices.Sorted(maps.Keys(packages)) {
		_, _, ok := spec.layerOf(rel)
		if !ok {
			out = append(out, Finding{
				Func:    rel,
				Message: fmt.Sprintf("package %s is in no layer. Add it to the layer table of the archtest", rel),
			})
		}
	}

	used := make([]int, len(allow))

	for _, site := range sites {
		fromLayer, fromUnit, okFrom := spec.layerOf(site.from)

		if site.sdk {
			out = appendSDK(out, &site, spec, fromLayer, okFrom, allow, used)

			continue
		}

		toLayer, toUnit, okTo := spec.layerOf(site.to)

		if !okFrom || !okTo || spec.permitsSite(&site, fromLayer, fromUnit, toLayer, toUnit) {
			continue
		}

		idx := slices.IndexFunc(allow, func(entry AllowedImport) bool {
			return entry.From == site.from && entry.To == site.to
		})
		if idx >= 0 && used[idx] < allow[idx].want() {
			used[idx]++

			continue
		}

		out = append(out, Finding{
			File: site.file, Line: site.line, Func: site.from, Type: site.to,
			Message: violationMessage(site, fromLayer, toLayer, toUnit == fromUnit, idx >= 0),
		})
	}

	return append(out, staleImports(allow, used)...), nil
}

// appendSDK adds the finding of one import of a client library, when the layer of the importer may not have it and the
// allow-list does not list it.
func appendSDK(
	out []Finding,
	site *importSite,
	spec *LayerSpec,
	layer Layer,
	known bool,
	allow []AllowedImport,
	used []int,
) []Finding {
	if !known || site.test || !spec.forbidsSDK(layer) {
		return out
	}

	idx := slices.IndexFunc(allow, func(entry AllowedImport) bool {
		return entry.From == site.from && entry.To == site.to
	})
	if idx >= 0 && used[idx] < allow[idx].want() {
		used[idx]++

		return out
	}

	kind := "the client library"
	if spec.isSDKPackage(site.to) {
		kind = "the package that carries a client library:"
	}

	what := fmt.Sprintf("%s (%s) imports %s %s", site.from, layer, kind, site.to)
	if idx >= 0 {
		what += ": one more than the allow-list says. Do not raise the count: fix the import"
	} else {
		what += ": only an adapter names a cloud, database or queue client. Move the code into an adapter package " +
			"and define the interface on the importing side"
	}

	return append(out, Finding{File: site.file, Line: site.line, Func: site.from, Type: site.to, Message: what})
}

// violationMessage is the text for the developer about one import against the direction.
func violationMessage(site importSite, fromLayer, toLayer Layer, sameUnit, listed bool) string {
	what := fmt.Sprintf("%s (%s) imports %s (%s)", site.from, fromLayer, site.to, toLayer)

	switch {
	case listed:
		return what + ": one more than the allow-list says. Do not raise the count: fix the import"
	case fromLayer == toLayer && !sameUnit:
		return what + ": adapters do not import each other. Put what they share in a shared package " +
			"(pkgs/ when it knows nothing of the application)"
	default:
		return what + ": a layer may import only the layers that the table lists for it. Move the code, or " +
			"define the interface on the importing side"
	}
}

// staleImports reports the entries of the allow-list that the imports do not fill.
func staleImports(allow []AllowedImport, used []int) []Finding {
	var out []Finding

	for i, entry := range allow {
		switch {
		case used[i] == 0:
			out = append(out, Finding{
				Func: entry.From, Type: entry.To,
				Message: fmt.Sprintf(
					"stale allow-list entry: %s does not import %s any more. Remove the entry", entry.From, entry.To),
			})
		case used[i] < entry.want():
			out = append(out, Finding{
				Func: entry.From, Type: entry.To,
				Message: fmt.Sprintf(
					"allow-list entry too high: %d file(s) of %s import %s, the entry says %d. Lower the count",
					used[i], entry.From, entry.To, entry.want()),
			})
		}
	}

	return out
}

// readImports lists the packages of each build and reads the import declarations of their non-test files. A file that
// several builds see is read once. It returns the imports of the module, sorted by file and line, and the relative
// paths of the packages that it saw.
func readImports(
	ctx context.Context,
	root string,
	builds []Build,
	spec *LayerSpec,
) ([]importSite, map[string]struct{}, error) {
	reader := &importReader{
		root:     root,
		spec:     spec,
		fset:     token.NewFileSet(),
		seen:     map[string]bool{},
		packages: map[string]struct{}{},
	}

	for _, build := range builds {
		pkgs, err := list(ctx, root, build, []string{allPackages}, nil)
		if err != nil {
			return nil, nil, err
		}

		err = reader.read(pkgs)
		if err != nil {
			return nil, nil, err
		}
	}

	slices.SortFunc(reader.sites, func(a, b importSite) int {
		if c := strings.Compare(a.file, b.file); c != 0 {
			return c
		}

		return a.line - b.line
	})

	return reader.sites, reader.packages, nil
}

// importReader collects the imports of the packages of a listing.
type importReader struct {
	fset     *token.FileSet
	seen     map[string]bool
	packages map[string]struct{}
	spec     *LayerSpec
	root     string
	sites    []importSite
}

// read adds the packages of one listing.
func (r *importReader) read(pkgs []listedPackage) error {
	for i := range pkgs {
		pkg := &pkgs[i]
		if pkg.Module == nil {
			continue
		}

		rel := relativePath(pkg.Module.Path, pkg.ImportPath)
		r.packages[rel] = struct{}{}

		files := slices.Clone(pkg.GoFiles)
		isTest := map[string]bool{}

		layer, _, known := r.spec.layerOf(rel)
		if known && slices.Contains(r.spec.TestLayers, layer) {
			for _, name := range slices.Concat(pkg.TestGoFiles, pkg.XTestGoFiles) {
				files = append(files, name)
				isTest[name] = true
			}
		}

		for _, name := range files {
			path := filepath.Join(pkg.Dir, name)
			if r.seen[path] {
				continue
			}

			r.seen[path] = true

			found, err := fileImports(r.fset, r.root, pkg.Module.Path, rel, path, r.spec)
			if err != nil {
				return err
			}

			for i := range found {
				found[i].test = isTest[name]
			}

			r.sites = append(r.sites, found...)
		}
	}

	return nil
}

// fileImports returns the imports of the module that one file declares.
func fileImports(fset *token.FileSet, root, modPath, from, path string, spec *LayerSpec) ([]importSite, error) {
	file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly|parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLoad, err)
	}

	rel, relErr := filepath.Rel(root, path)
	if relErr != nil {
		rel = path
	}

	var out []importSite

	for _, imp := range file.Imports {
		target, unquoteErr := strconv.Unquote(imp.Path.Value)
		if unquoteErr != nil {
			continue
		}

		if target != modPath && !strings.HasPrefix(target, modPath+"/") {
			if spec.isSDK(target) {
				out = append(out, importSite{
					from: from, to: target, sdk: true,
					file: filepath.ToSlash(rel), line: fset.Position(imp.Pos()).Line,
				})
			}

			continue
		}

		dest := relativePath(modPath, target)
		out = append(out, importSite{
			from: from,
			to:   dest,
			file: filepath.ToSlash(rel),
			line: fset.Position(imp.Pos()).Line,
		})

		if spec.isSDKPackage(dest) {
			out = append(out, importSite{
				from: from, to: dest, sdk: true,
				file: filepath.ToSlash(rel), line: fset.Position(imp.Pos()).Line,
			})
		}
	}

	return out, nil
}

// relativePath is an import path relative to the root of the module; the root package is ".".
func relativePath(modPath, importPath string) string {
	rel := strings.TrimPrefix(strings.TrimPrefix(importPath, modPath), "/")
	if rel == "" {
		return rootPath
	}

	return rel
}

package archtest

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/types"
	"path/filepath"
	"runtime"
	"sync"
)

// checked is the result of type-checking one package of a listing.
type checked struct {
	pkg   *types.Package
	info  *types.Info
	files []*ast.File
	err   error
	done  chan struct{}
}

// build type-checks the packages of one listing from source and looks at the assertions of the packages of the module.
//
// The listing is in dependency order. Every package is checked once, as soon as its imports are: the packages of the
// module in full, everything else without function bodies (the check needs the declarations only). Nothing is compiled.
func (s *scanner) build(pkgs []listedPackage) error {
	for i := range pkgs {
		if !pkgs[i].DepOnly && pkgs[i].Module != nil && s.modulePath == "" {
			s.modulePath = pkgs[i].Module.Path
		}
	}

	results := make(map[string]*checked, len(pkgs))
	for i := range pkgs {
		results[pkgs[i].ImportPath] = &checked{done: make(chan struct{})}
	}

	slots := make(chan struct{}, runtime.GOMAXPROCS(0))

	var wg sync.WaitGroup

	for i := range pkgs {
		wg.Add(1)

		go func(pkg *listedPackage) {
			defer wg.Done()

			res := results[pkg.ImportPath]
			defer close(res.done)

			if pkg.ImportPath == "unsafe" {
				res.pkg = types.Unsafe

				return
			}

			// wait for the imports before taking a slot, so that a waiting package never holds one
			for _, path := range pkg.imports() {
				if dep := results[pkg.resolve(path)]; dep != nil {
					<-dep.done
				}
			}

			slots <- struct{}{}

			defer func() { <-slots }()

			s.check(pkg, res, results)
		}(&pkgs[i])
	}

	wg.Wait()

	for i := range pkgs {
		if pkgs[i].DepOnly {
			continue
		}

		res := results[pkgs[i].ImportPath]
		if res.err != nil {
			return res.err
		}

		pkg := &pkgs[i]

		for _, name := range pkg.GoFiles {
			s.seen[filepath.Join(pkg.Dir, name)] = true
		}

		for _, file := range res.files {
			if ast.IsGenerated(file) {
				continue
			}

			for _, decl := range file.Decls {
				s.decl(file, decl, func(rel, name string, operand, target ast.Expr) {
					s.assertion(rel, name, operand, target, res.info)
				})
			}
		}
	}

	return nil
}

// imports are the import paths of a package, as its files write them.
func (p *listedPackage) imports() []string {
	paths := make([]string, 0, len(p.Imports))
	paths = append(paths, p.Imports...)

	return paths
}

// resolve maps an import path of a file to the path of the listed package (a vendored package has another one).
func (p *listedPackage) resolve(path string) string {
	if mapped, ok := p.ImportMap[path]; ok {
		return mapped
	}

	return path
}

// listImporter hands out the packages that were checked before.
type listImporter struct {
	pkg     *listedPackage
	results map[string]*checked
}

// Import implements [types.Importer].
func (l listImporter) Import(path string) (*types.Package, error) {
	if path == "unsafe" {
		return types.Unsafe, nil
	}

	res := l.results[l.pkg.resolve(path)]
	if res == nil || res.pkg == nil {
		return nil, fmt.Errorf("%w: %s is not in the listing of %s", ErrLoad, path, l.pkg.ImportPath)
	}

	return res.pkg, nil
}

// check parses and type-checks one package. A package of the module that does not type-check is an error; for any
// other package the errors are dropped, as the declarations that did check are all the scan needs.
func (s *scanner) check(pkg *listedPackage, res *checked, results map[string]*checked) {
	own := !pkg.DepOnly

	var files []*ast.File

	// comments matter to the packages of the module only (the "Code generated" header)
	mode := parser.SkipObjectResolution
	if own {
		mode |= parser.ParseComments
	}

	for _, name := range pkg.GoFiles {
		file, err := parser.ParseFile(s.fset, filepath.Join(pkg.Dir, name), nil, mode)
		if err != nil {
			if own {
				res.err = fmt.Errorf("%w: %w", ErrLoad, err)

				return
			}

			continue
		}

		files = append(files, file)
	}

	var typeErrs []error

	conf := types.Config{
		Importer:         listImporter{pkg: pkg, results: results},
		IgnoreFuncBodies: !own,
		FakeImportC:      true,
		Error:            func(err error) { typeErrs = append(typeErrs, err) },
	}

	if pkg.Module != nil && pkg.Module.GoVersion != "" {
		conf.GoVersion = "go" + pkg.Module.GoVersion
	}

	var info *types.Info

	if own {
		info = &types.Info{Types: map[ast.Expr]types.TypeAndValue{}}
	}

	// the errors are collected: a file of a package that does not type-check cannot be judged
	res.pkg, _ = conf.Check(pkg.ImportPath, s.fset, files, info)
	res.info, res.files = info, files

	if own && len(typeErrs) > 0 {
		res.err = fmt.Errorf("%w: %s: %w", ErrLoad, pkg.ImportPath, errors.Join(typeErrs...))
	}
}

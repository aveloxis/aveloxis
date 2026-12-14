// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Reviews 49 to 51: the Gradle reader reaches the file system only through
// gradle_fs.go, which holds the clone's os.Root.
func TestTheGradleReaderTouchesFilesOnlyThroughItsResolver(t *testing.T) {
	for _, p := range gradleFileSystemUses(t, nil) {
		t.Error(p)
	}
}

// gradleFSAllowedImports are the only packages a file of the Gradle reader
// other than the resolver's may import: the ones it needs today, none of
// which reaches a file (review 52, F6: a deny-list let text/template,
// go/parser, net/http, debug/elf, go/build, os/user and mime through). A
// new import is a reviewed change to this list.
var gradleFSAllowedImports = map[string]bool{
	"errors": true, "fmt": true, "log/slog": true, "math/bits": true, "path/filepath": true, "regexp": true,
	"sort": true, "strconv": true, "strings": true, "unicode": true, "unicode/utf16": true, "unicode/utf8": true,
	"github.com/aveloxis/aveloxis/internal/model": true,
}

// gradleFSHandle: t is, or holds (pointer, slice, map, array, a type
// argument, an interface's method), a handle on the file system: *os.Root,
// *os.File, an fs.FS or fs.File (review 52, F5: such a value reached
// through an interface or a type parameter escaped the pin).
func gradleFSHandle(t types.Type) bool {
	seen := map[types.Type]bool{}
	var walk func(t types.Type) bool
	walk = func(t types.Type) bool {
		if t == nil || seen[t] {
			return false
		}
		seen[t] = true
		switch x := t.(type) {
		case *types.Pointer:
			return walk(x.Elem())
		case *types.Slice:
			return walk(x.Elem())
		case *types.Array:
			return walk(x.Elem())
		case *types.Map:
			return walk(x.Key()) || walk(x.Elem())
		case *types.Chan:
			return walk(x.Elem())
		case *types.Alias:
			return walk(types.Unalias(x))
		case *types.Named:
			if o := x.Obj(); o.Pkg() != nil {
				switch o.Pkg().Path() + "." + o.Name() {
				case "os.Root", "os.File", "io/fs.FS", "io/fs.File", "io/fs.ReadDirFS", "io/fs.ReadFileFS", "io/fs.StatFS", "io/fs.SubFS", "io/fs.GlobFS":
					return true
				}
			}
			if args := x.TypeArgs(); args != nil {
				for i := 0; i < args.Len(); i++ {
					if walk(args.At(i)) {
						return true
					}
				}
			}
			return false
		case *types.Signature:
			for _, tup := range []*types.Tuple{x.Params(), x.Results()} {
				for i := 0; i < tup.Len(); i++ {
					if walk(tup.At(i).Type()) {
						return true
					}
				}
			}
		case *types.TypeParam:
			return walk(x.Constraint())
		case *types.Interface:
			for i := 0; i < x.NumMethods(); i++ {
				if walk(x.Method(i).Type()) {
					return true
				}
			}
			for i := 0; i < x.NumEmbeddeds(); i++ {
				if walk(x.EmbeddedType(i)) {
					return true
				}
			}
		}
		return false
	}
	return walk(t)
}

// gradleFSPure are the names of the file-system packages a file of the
// Gradle reader other than the resolver's may use (it imports none of them
// but path/filepath): path arithmetic, and a listing entry's own values.
var gradleFSPure = map[string]bool{
	"path/filepath.Join": true, "path/filepath.Clean": true, "path/filepath.Rel": true, "path/filepath.Dir": true,
	"path/filepath.Base": true, "path/filepath.Ext": true, "path/filepath.IsAbs": true, "path/filepath.Split": true,
	"path/filepath.ToSlash": true, "path/filepath.FromSlash": true, "path/filepath.VolumeName": true,
	"path/filepath.SplitList": true, "path/filepath.Separator": true, "path/filepath.ListSeparator": true,
	"path/filepath.SkipDir": true, "io/fs.SkipDir": true,
	// fs.DirEntry's Name, IsDir, Type and FileMode's IsDir, IsRegular:
	// what the listing already read. Not Info, which stats the file.
	"io/fs.Name": true, "io/fs.IsDir": true, "io/fs.Type": true, "io/fs.IsRegular": true,
}

// gradleFSSanctioned are the functions outside the resolver's file the
// Gradle reader may call although they reach the file system: the pom
// reader's entry points (a platform or BOM is a pom; the pom tree reads
// under its own clone guard), by receiver type and name exactly.
var gradleFSSanctioned = map[string]bool{
	"pomTree.obtain": true, "pomTree.effective": true, "pomTree.newEffective": true, "mvnEffective.managedVersion": true,
}

var (
	gradleFSImporterOnce sync.Once
	gradleFSImporter     types.ImporterFrom
	gradleFSFset         = token.NewFileSet()
)

type gradleFSRootImporter struct {
	from types.ImporterFrom
	dir  string
}

func (r gradleFSRootImporter) Import(path string) (*types.Package, error) {
	return r.from.ImportFrom(path, r.dir, 0)
}

// gradleFSKey names a function or method as receiver type and name.
func gradleFSKey(o types.Object) string {
	fn, ok := o.(*types.Func)
	if !ok {
		return o.Name()
	}
	recv := fn.Type().(*types.Signature).Recv()
	if recv == nil {
		return fn.Name()
	}
	rt := recv.Type()
	if p, ok := rt.(*types.Pointer); ok {
		rt = p.Elem()
	}
	if named, ok := rt.(*types.Named); ok {
		return named.Obj().Name() + "." + fn.Name()
	}
	return fn.Name()
}

// gradleFileSystemUses type-checks the package's non-test files (with extra
// ones added, for the plants) and returns the problems: in a file of the
// Gradle reader other than the resolver's (the file that declares
// gradleOSRoot), an import of a file-system package; a use of anything of
// os, io/fs, io/ioutil or path/filepath outside gradleFSPure (a method
// value, a method of their types); a use of a function, method or package
// variable of the package that touches the file system and is neither the
// resolver's nor sanctioned. Touching: a function whose body, or a variable
// whose initializer, uses such a thing or something that touches (a fixed
// point; generic instances by their origin; an interface method by every
// method of that name in the package).
func gradleFileSystemUses(t *testing.T, extra map[string]string) []string {
	t.Helper()
	root := srctest.Root(t)
	dir := filepath.Join(root, "internal", "manifest")
	gradleFSImporterOnce.Do(func() {
		gradleFSImporter = importer.ForCompiler(gradleFSFset, "source", nil).(types.ImporterFrom)
	})
	var files []*ast.File
	for name, src := range srctest.PackageFiles(t, "internal/manifest", 25) {
		if ok, err := build.Default.MatchFile(dir, filepath.Base(name)); err != nil || !ok {
			continue
		}
		f, err := parser.ParseFile(gradleFSFset, filepath.Join(dir, filepath.Base(name)), src, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	for name, src := range extra {
		f, err := parser.ParseFile(gradleFSFset, filepath.Join(dir, name), src, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	info := &types.Info{Uses: map[*ast.Ident]types.Object{}, Defs: map[*ast.Ident]types.Object{}, Types: map[ast.Expr]types.TypeAndValue{}}
	var typeErrs []string
	conf := types.Config{Importer: gradleFSRootImporter{gradleFSImporter, root}, Error: func(err error) { typeErrs = append(typeErrs, err.Error()) }}
	_, _ = conf.Check("github.com/aveloxis/aveloxis/internal/manifest", gradleFSFset, files, info)
	if len(typeErrs) > 0 {
		t.Fatalf("internal/manifest does not type-check here: %s", strings.Join(typeErrs[:min(3, len(typeErrs))], "; "))
	}
	const self = "github.com/aveloxis/aveloxis/internal/manifest"
	fsPkg := map[string]bool{"os": true, "io/fs": true, "io/ioutil": true, "path/filepath": true, "syscall": true, "os/exec": true, "reflect": true, "unsafe": true}
	fileOf := func(pos token.Pos) string { return filepath.Base(gradleFSFset.Position(pos).Filename) }
	fsUse := func(obj types.Object) bool {
		if obj == nil || obj.Pkg() == nil {
			return false
		}
		path := obj.Pkg().Path()
		if !fsPkg[path] && !strings.HasPrefix(path, "archive/") {
			return false
		}
		if _, isType := obj.(*types.TypeName); isType {
			return false
		}
		return !gradleFSPure[path+"."+obj.Name()]
	}
	origin := func(obj types.Object) types.Object {
		switch o := obj.(type) {
		case *types.Func:
			return o.Origin()
		case *types.Var:
			return o.Origin()
		}
		return obj
	}
	resolverFile := ""
	for _, f := range files {
		for _, d := range f.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Name.Name == "gradleOSRoot" && fn.Recv != nil {
				resolverFile = fileOf(fn.Pos())
			}
		}
	}
	if resolverFile == "" {
		t.Fatal("no file declares gradleOSRoot: the package moved")
	}
	sanctioned := func(o types.Object) bool {
		return fileOf(o.Pos()) == resolverFile || gradleFSSanctioned[gradleFSKey(o)]
	}
	// Each declaration's uses: a function's body, a package variable's
	// initializer.
	touches := map[types.Object]bool{}
	uses := map[types.Object][]types.Object{}
	methodsByName := map[string][]types.Object{}
	scan := func(owner types.Object, n ast.Node) {
		ast.Inspect(n, func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok {
				return true
			}
			obj := origin(info.Uses[id])
			if fsUse(obj) {
				touches[owner] = true
			}
			if obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == self {
				switch obj.(type) {
				case *types.Func, *types.Var:
					uses[owner] = append(uses[owner], obj)
				}
			}
			return true
		})
	}
	for _, f := range files {
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				obj := info.Defs[d.Name]
				if d.Recv != nil {
					methodsByName[d.Name.Name] = append(methodsByName[d.Name.Name], obj)
				}
				if d.Body != nil {
					scan(obj, d.Body)
				}
			case *ast.GenDecl:
				for _, sp := range d.Specs {
					vs, ok := sp.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for _, name := range vs.Names {
						if obj := info.Defs[name]; obj != nil {
							for _, v := range vs.Values {
								scan(obj, v)
							}
						}
					}
				}
			}
		}
	}
	// An interface's method touches when a method of that name does.
	isInterfaceMethod := func(o types.Object) bool {
		fn, ok := o.(*types.Func)
		if !ok {
			return false
		}
		recv := fn.Type().(*types.Signature).Recv()
		return recv != nil && types.IsInterface(recv.Type())
	}
	for changed := true; changed; {
		changed = false
		for owner, cs := range uses {
			if touches[owner] {
				continue
			}
			for _, c := range cs {
				hit := touches[c] && !sanctioned(c)
				if !hit && isInterfaceMethod(c) {
					for _, m := range methodsByName[c.Name()] {
						if touches[m] && !sanctioned(m) {
							hit = true
						}
					}
				}
				if hit {
					touches[owner], changed = true, true
					break
				}
			}
		}
	}
	var problems []string
	examined := map[string]bool{}
	for _, f := range files {
		name := fileOf(f.Pos())
		if !strings.HasPrefix(name, "gradle") || name == resolverFile {
			continue
		}
		examined[name] = true
		for _, im := range f.Imports {
			path, _ := strconv.Unquote(im.Path.Value)
			if !gradleFSAllowedImports[path] {
				problems = append(problems, fmt.Sprintf("%s imports %s, not on the Gradle reader's allow-list", gradleFSFset.Position(im.Pos()), path))
			}
		}
	}
	// A value whose type is, or holds, a file-system handle (by type:
	// through an interface, a type argument, an alias).
	for expr, tv := range info.Types {
		name := fileOf(expr.Pos())
		if !strings.HasPrefix(name, "gradle") || name == resolverFile || tv.IsType() {
			continue
		}
		if gradleFSHandle(tv.Type) {
			problems = append(problems, fmt.Sprintf("%s holds a file-system handle (%s): only the resolver may", gradleFSFset.Position(expr.Pos()), tv.Type))
		}
	}
	for id, obj := range info.Uses {
		name := fileOf(id.Pos())
		if !strings.HasPrefix(name, "gradle") || name == resolverFile {
			continue
		}
		obj = origin(obj)
		touching := touches[obj] && !sanctioned(obj)
		if !touching && isInterfaceMethod(obj) {
			for _, m := range methodsByName[obj.Name()] {
				if touches[m] && !sanctioned(m) {
					touching = true
				}
			}
		}
		switch {
		case fsUse(obj):
			problems = append(problems, fmt.Sprintf("%s uses %s.%s: the Gradle reader reaches files only through its resolver",
				gradleFSFset.Position(id.Pos()), obj.Pkg().Path(), obj.Name()))
		case touching:
			problems = append(problems, fmt.Sprintf("%s uses %s, which touches the file system outside the resolver",
				gradleFSFset.Position(id.Pos()), gradleFSKey(obj)))
		}
	}
	if len(examined) < 7 {
		t.Fatalf("examined %d files of the Gradle reader besides the resolver's; the package moved", len(examined))
	}
	sort.Strings(problems)
	return problems
}

// Reviews 51 and 52's plants (P01-P30, but P15, a method value of a
// resolver function): each reaches the file system from a file of the
// Gradle reader by another way; every one is caught, in the Gradle file.
func TestEveryWayToTheFileSystemIsCaught(t *testing.T) {
	plants := map[string]map[string]string{
		"P01": {"zzh01.go": "package manifest\nimport \"os\"\nvar zz01L = os.Lstat\n",
			"gradle_zz01.go": "package manifest\nfunc (t *gradleTree) zz01(p string) { _, _ = zz01L(p) }\n"},
		"P02": {"zzh02.go": "package manifest\nimport \"os\"\nvar zz02R = func(p string) ([]byte, error) { return os.ReadFile(p) }\n",
			"gradle_zz02.go": "package manifest\nfunc (t *gradleTree) zz02(p string) { _, _ = zz02R(p) }\n"},
		"P03": {"zzh03.go": "package manifest\nimport \"os\"\ntype zz03Box[T any] struct{}\nfunc (zz03Box[T]) rd(p string) ([]byte, error) { return os.ReadFile(p) }\n",
			"gradle_zz03.go": "package manifest\nfunc (t *gradleTree) zz03(p string) { _, _ = zz03Box[int]{}.rd(p) }\n"},
		"P04": {"zzh04.go": "package manifest\nimport \"os\"\nfunc zz04Rd[T any](p string) ([]byte, error) { return os.ReadFile(p) }\n",
			"gradle_zz04.go": "package manifest\nfunc (t *gradleTree) zz04(p string) { _, _ = zz04Rd[int](p) }\n"},
		"P05": {"gradle_zz05.go": "package manifest\nimport \"syscall\"\nfunc (t *gradleTree) zz05(p string) { _, _ = syscall.Open(p, 0, 0) }\n"},
		"P06": {"gradle_zz06.go": "package manifest\nimport \"os/exec\"\nfunc (t *gradleTree) zz06(p string) { _, _ = exec.Command(\"cat\", p).Output() }\n"},
		"P07": {"zzh07.go": "package manifest\nimport \"os\"\ntype zz07R interface{ rd(string) ([]byte, error) }\ntype zz07I struct{}\nfunc (zz07I) rd(p string) ([]byte, error) { return os.ReadFile(p) }\n",
			"gradle_zz07.go": "package manifest\nfunc (t *gradleTree) zz07(p string) { var r zz07R = zz07I{}; _, _ = r.rd(p) }\n"},
		"P08": {"zzh08.go": "package manifest\nimport \"os\"\ntype pomZZ08 struct{}\nfunc (pomZZ08) rd(p string) ([]byte, error) { return os.ReadFile(p) }\n",
			"gradle_zz08.go": "package manifest\nfunc (t *gradleTree) zz08(p string) { _, _ = pomZZ08{}.rd(p) }\n"},
		"P09": {"zzh09.go": "package manifest\nimport \"os\"\nvar zz09F any = os.ReadFile\n",
			"gradle_zz09.go": "package manifest\nimport \"reflect\"\nfunc (t *gradleTree) zz09(p string) { reflect.ValueOf(zz09F).Call([]reflect.Value{reflect.ValueOf(p)}) }\n"},
		"P10": {"gradle_zz10.go": "package manifest\nimport \"archive/zip\"\nfunc (t *gradleTree) zz10(p string) { _, _ = zip.OpenReader(p) }\n"},
		"P11": {"zzh11.go": "package manifest\nimport \"os\"\ntype zz11T struct{}\nfunc (zz11T) rd(p string) ([]byte, error) { return os.ReadFile(p) }\n",
			"gradle_zz11.go": "package manifest\nfunc (t *gradleTree) zz11(p string) { _, _ = zz11T{}.rd(p) }\n"},
		"P12": {"gradle_zz12.go": "package manifest\nfunc (t *gradleTree) zz12(p string) { es, _, _ := t.gradleList(p); for _, e := range es { _, _ = e.Info() } }\n"},
		"P13": {"gradle_zz13.go": "package manifest\nimport (\"io/fs\"; \"os\")\nfunc (t *gradleTree) zz13(p string) { _, _ = fs.ReadFile(os.DirFS(p), \"x\") }\n"},
		"P14": {"zzh14.go": "package manifest\nimport \"os\"\nvar zz14D, _ = os.ReadFile(\"/etc/hosts\")\n",
			"gradle_zz14.go": "package manifest\nfunc (t *gradleTree) zz14() int { return len(zz14D) }\n"},
		"P17": {"gradle_zz17.go": "package manifest\ntype zz17R interface{ ReadFile(string) ([]byte, error) }\nfunc (t *gradleTree) zz17(p string) []byte { r, _ := t.gradleOSRoot(); var x zz17R = r; b, _ := x.ReadFile(p); return b }\n"},
		"P18": {"zzh18.go": "package manifest\nimport \"os\"\ntype zz18Root = os.Root\n",
			"gradle_zz18.go": "package manifest\ntype zz18R interface{ ReadFile(string) ([]byte, error) }\nfunc (t *gradleTree) zz18(p string) { _ = t.gradleAt(p, func(r *zz18Root, n string) error { var x zz18R = r; _, err := x.ReadFile(n); return err }) }\n"},
		"P19": {"gradle_zz19.go": "package manifest\ntype zz19W interface{ WriteFile(string, []byte, zz19M) error }\nfunc (t *gradleTree) zz19() { r, _ := t.gradleOSRoot(); var x zz19W = r; _ = x.WriteFile(\"settings.gradle\", nil, 0o644) }\n",
			"zzh19.go": "package manifest\nimport \"io/fs\"\ntype zz19M = fs.FileMode\n"},
		"P20": {"gradle_zz20.go": "package manifest\nfunc zz20G[T interface{ ReadFile(string) ([]byte, error) }](x T, p string) []byte { b, _ := x.ReadFile(p); return b }\nfunc (t *gradleTree) zz20(p string) { r, _ := t.gradleOSRoot(); _ = zz20G(r, p) }\n"},
		"P21": {"gradle_zz21.go": "package manifest\ntype zz21O interface{ Name() string }\nfunc (t *gradleTree) zz21() string { r, _, _ := t.gradleDirRoot(\"a\"); var x zz21O = r; return x.Name() }\n"},
		"P22": {"gradle_zz22.go": "package manifest\nimport \"text/template\"\nfunc (t *gradleTree) zz22(p string) { _, _ = template.ParseFiles(p) }\n"},
		"P23": {"gradle_zz23.go": "package manifest\nimport (\"go/parser\"; \"go/token\")\nfunc (t *gradleTree) zz23(p string) { _, _ = parser.ParseFile(token.NewFileSet(), p, nil, parser.ParseComments) }\n"},
		"P24": {"gradle_zz24.go": "package manifest\nimport \"net/http\"\nfunc (t *gradleTree) zz24(p string) { _, _ = http.Dir(p).Open(\"x\") }\n"},
		"P25": {"gradle_zz25.go": "package manifest\nimport \"debug/elf\"\nfunc (t *gradleTree) zz25(p string) { _, _ = elf.Open(p) }\n"},
		"P26": {"gradle_zz26.go": "package manifest\nimport \"go/build\"\nfunc (t *gradleTree) zz26(p string) { _, _ = build.ImportDir(p, 0) }\n"},
		"P27": {"gradle_zz27.go": "package manifest\nimport \"html/template\"\nfunc (t *gradleTree) zz27(p string) { _, _ = template.ParseGlob(p + \"/*\") }\n"},
		"P28": {"zzh28.go": "package manifest\nimport \"io/fs\"\ntype zz28O interface{ Open(string) (fs.File, error) }\nfunc zz28Read(o zz28O, p string) { f, err := o.Open(p); if err == nil { var b [64]byte; _, _ = f.Read(b[:]) } }\n",
			"gradle_zz28.go": "package manifest\ntype zz28F interface{ FS() zz28FS }\nfunc (t *gradleTree) zz28(p string) { r, _ := t.gradleOSRoot(); zz28Read(zz28Wrap{r}, p) }\n",
			"zzh28b.go":      "package manifest\nimport (\"io/fs\"; \"os\")\ntype zz28FS = fs.FS\ntype zz28Wrap struct{ r *os.Root }\nfunc (w zz28Wrap) Open(p string) (fs.File, error) { return w.r.FS().Open(p) }\n"},
		"P29": {"gradle_zz29.go": "package manifest\nimport \"os/user\"\nfunc (t *gradleTree) zz29() { _, _ = user.Current() }\n"},
		"P30": {"gradle_zz30.go": "package manifest\nimport \"mime\"\nfunc (t *gradleTree) zz30() { _ = mime.TypeByExtension(\".x\") }\n"},
		"P16": {"zzh16.go": "package manifest\nimport \"os\"\nfunc zz16B(p string) ([]byte, error) { return os.ReadFile(p) }\nfunc zz16A(p string) { _, _ = zz16B(p) }\n",
			"gradle_zz16.go": "package manifest\nfunc (t *gradleTree) zz16(p string) { zz16A(p) }\n"},
	}
	for name, extra := range plants {
		caught := false
		for _, p := range gradleFileSystemUses(t, extra) {
			for f := range extra {
				if strings.HasPrefix(f, "gradle_") && strings.Contains(p, f) {
					caught = true
				}
			}
		}
		if !caught {
			t.Errorf("%s escapes the pin", name)
		}
	}
}

// The resolver (os.Root) against the kernel: every path below is opened by
// open(2) and the kernel names what it opened (gradleKernelPath: F_GETPATH
// on darwin, /proc/self/fd on linux). Where the resolver gives a file, it is
// the kernel's file, never another and never one the kernel refuses; where
// they differ, the resolver refuses (out and back in, an absolute link, a
// link that leaves the clone). The tree is built under the host's resolved
// temporary directory, so the host's own links (macOS's /var) count for
// nothing; the shapes are reviews 50 and 51's, both spellings of the root.
func TestTheResolverIsTheOSsResolution(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(base, "clone")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []string{"clone/sub/deep/y", "clone/pa", "clone/pb/lib", "clone/d", "outside/sub", "clone2", "clone/nl\ndir"} {
		must(os.MkdirAll(filepath.Join(base, d), 0o755))
	}
	for _, f := range []string{"clone/x.gradle", "clone/sub/x.gradle", "clone/sub/deep/x.gradle", "clone/sub/deep/y/x.gradle", "clone/pa/x.gradle",
		"clone/pb/lib/x.gradle", "outside/x.gradle", "outside/sub/x.gradle", "clone2/x.gradle", "clone/nl\ndir/x.gradle"} {
		must(os.WriteFile(filepath.Join(base, f), []byte(f), 0o644))
	}
	ln := func(l, target string) { must(os.Symlink(target, filepath.Join(root, l))) }
	chain := func(prefix string, n int, last string) {
		for i := 0; i < n; i++ {
			target := fmt.Sprintf("%s%d", prefix, i+1)
			if i == n-1 {
				target = last
			}
			ln(fmt.Sprintf("%s%d", prefix, i), target)
		}
	}
	ln("m", "sub/deep")
	ln("sub/m2", "deep/y")
	ln("sub/deep/m3", "y")
	ln("mabs", root+"/sub/deep")
	ln("mrel", "sub/deep/y")
	ln("n01", "m/../x.gradle")
	ln("sub/n02", "m2/../x.gradle")
	ln("sub/deep/n03", "m3/../../x.gradle")
	ln("n04", "mabs/../x.gradle")
	ln("n05", "mrel/..")
	ln("chA", "chB")
	ln("chB", "sub/deep")
	ln("n07", "chA/../x.gradle")
	ln("n09", "../clone/x.gradle")
	ln("n10", strings.Repeat("../", 40)+"nonexistent/x.gradle")
	ln("n10b", "sub/../../clone/x.gradle")
	ln("n11", "sub//x.gradle")
	ln("n12", "sub/./x.gradle")
	ln("n13", "sub/x.gradle/.")
	ln("n14", "./")
	ln("n15", "sub/x.gradle//")
	ln("n16", ".//.//sub///deep//x.gradle")
	ln("n17", "x.gradle/..") // ENOTDIR (review 51, H1)
	ln("n18", "sub/x.gradle/../deep/x.gradle")
	ln("lf", "x.gradle")
	ln("n18b", "lf/../sub/x.gradle")
	ln("n18d", "nothere/../x.gradle")
	ln("n19", root+"/sub/x.gradle")
	ln("n23", root+"/")
	ln("n25", "sub/..")
	ln("n26b", root+"/../outside/x.gradle")
	ln("pa/lib", "../sub/deep")
	ln("pa/q", "lib/../x.gradle")
	ln("pa/q2", "lib/../../x.gradle")
	ln("pre", "../clone2")
	ln("outexists", "../outside")
	ln("hop", "outexists/../clone/x.gradle")
	ln("slash", "/")
	ln("loop1", "loop1")
	ln("la", "lb")
	ln("lb", "la")
	ln("sub/deep/top", "../..")
	ln("sub/up1", "..")
	ln("nl\nlink", "nl\ndir")
	ln("badlink", "bad\xffdir")
	ln("n30", "nl\ndir/../sub/x.gradle")
	chain("c31_", 31, "x.gradle")
	chain("c32_", 32, "x.gradle") // macOS follows 32 (review 51, L1)
	chain("c33_", 33, "x.gradle")
	chain("c40_", 40, "x.gradle")
	chain("c41_", 41, "x.gradle")
	chain("dch", 20, "sub")
	for i := 0; i < 20; i++ {
		target := fmt.Sprintf("fch%d", i+1)
		if i == 19 {
			target = "x.gradle"
		}
		ln(fmt.Sprintf("sub/fch%d", i), target)
	}
	must(os.Symlink("clone", filepath.Join(base, "rootlink")))
	queries := []string{"x.gradle", "n01", "sub/n02", "sub/deep/n03", "n04", "n05/x.gradle", "n07", "n09", "n10", "n10b",
		"n11", "n12", "n13", "n14/x.gradle", "n15", "n16", "n17", "n17/x.gradle", "n18", "n18b", "n18d", "x.gradle/y",
		"n19", "n23/x.gradle", "n25/x.gradle", "n26b", "pa/q", "pa/q2", "pa/lib/x.gradle", "pb/lib/x.gradle", "pre/x.gradle",
		"outexists/x.gradle", "hop", "slash/etc/hosts", "loop1", "loop1/x", "la", "la/x.gradle",
		strings.Repeat("sub/deep/top/", 20) + "x.gradle", strings.Repeat("sub/up1/", 40) + "x.gradle",
		"nl\nlink/x.gradle", "badlink/x.gradle", "n30", "c31_0", "c32_0", "c33_0", "c40_0", "c41_0", "dch0/fch0", "dch0/x.gradle",
		// Again, through the directories now kept open.
		"m/x.gradle", "pb/lib/x.gradle", "pa/lib/x.gradle", "dch0/fch0", "sub/x.gradle", "sub/deep/x.gradle"}
	for _, troot := range []string{root, filepath.Join(base, "rootlink")} {
		tr := &gradleTree{root: troot}
		for _, q := range queries {
			p := filepath.Clean(troot + "/" + q) // the reader's paths are cleaned (filepath.Join), as Gradle's FileResolver cleans them
			kp, kerr := gradleKernelPath(t, p)
			fi, ok := tr.gradleStat(p)
			if !ok {
				continue // refused: never wrong
			}
			if kerr != nil {
				t.Errorf("%s (%s): the resolver gives a file; the kernel refuses it (%v)", q, troot, kerr)
				continue
			}
			if _, inside := gradleRelIn(base+"/clone", kp); !inside {
				t.Errorf("%s (%s): the resolver gives a file; the kernel opens %q, outside the clone", q, troot, kp)
				continue
			}
			kfi, err := os.Stat(kp)
			if err != nil || !os.SameFile(fi, kfi) {
				t.Errorf("%s (%s): the resolver gives another file than the kernel's %q", q, troot, kp)
			}
		}
	}
}

// gradleRelIn is p relative to root when p is root or below it.
func gradleRelIn(root, p string) (string, bool) {
	r, err := filepath.Rel(root, p)
	if err != nil || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) {
		return "", false
	}
	return r, true
}

// A sibling whose name begins with the clone's (clone2) is outside, by a
// relative or an absolute link.
func TestASiblingNamedLikeTheCloneIsOutside(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(base, "clone")
	for _, d := range []string{"clone", "clone2"} {
		if err := os.MkdirAll(filepath.Join(base, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(base, "clone2", "x.gradle"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	for l, target := range map[string]string{"pre": "../clone2", "preabs": base + "/clone2"} {
		if err := os.Symlink(target, filepath.Join(root, l)); err != nil {
			t.Fatal(err)
		}
	}
	tr := &gradleTree{root: root}
	for _, q := range []string{"pre/x.gradle", "preabs/x.gradle", "../clone2/x.gradle"} {
		if _, ok := tr.gradleFile(filepath.Join(root, q)); ok {
			t.Errorf("%s: readable", q)
		}
	}
}

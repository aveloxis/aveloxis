// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"bytes"
	"errors"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// scripts/build-docs.sh (0.29.305, operator 2026-12-03) is README's "Build
// docs" recipe. The recipe before it deleted the tracked search index and
// built in place, so a build that stopped (no Sphinx, a toolchain at other
// versions, a warning under -W) left the tracked docs/_build without its
// index or half rewritten. The script checks the toolchain against
// docs/requirements.txt, builds beside the tracked tree from nothing, and
// swaps the result in only after a clean build. These tests run it on a
// scratch docs tree (AVELOXIS_DOCS_DIR), never on the checkout's.

// buildDocsTools are the programs the script runs besides bash and the
// toolchain; the tests give it a PATH holding only these, so no
// sphinx-build or python of the test machine is found by accident.
var buildDocsTools = []string{"dirname", "mktemp", "mv", "rm", "mkdir", "rmdir", "readlink", "date"}

// buildDocsCmd is the script's command with PATH holding only
// buildDocsTools (a tool shims names is that shim instead; a name shims
// holds that is not a tool, such as python3, is put on PATH too), HOME a
// scratch directory (the default virtualenv is under it), and env (a HOME
// in env replaces the scratch one).
func buildDocsCmd(t *testing.T, shims map[string]string, env ...string) *exec.Cmd {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not installed")
	}
	bin := t.TempDir()
	for name, body := range shims {
		writeExecutable(t, filepath.Join(bin, name), body)
	}
	for _, tool := range buildDocsTools {
		if _, ok := shims[tool]; ok {
			continue
		}
		p, err := exec.LookPath(tool)
		if err != nil {
			t.Fatalf("%s is not on PATH: the script needs it", tool)
		}
		if err := os.Symlink(p, filepath.Join(bin, tool)); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command(bash, filepath.Join(srctest.Root(t), "scripts", "build-docs.sh"))
	cmd.Env = append([]string{"PATH=" + bin, "HOME=" + t.TempDir()}, env...)
	return cmd
}

// buildDocsRun runs buildDocsCmd without shims.
func buildDocsRun(t *testing.T, env ...string) (string, error) {
	t.Helper()
	out, err := buildDocsCmd(t, nil, env...).CombinedOutput()
	return string(out), err
}

// scratchDocsTree is a docs tree with the checkout's requirements.txt and a
// stand-in for the tracked site: docs/_build/html with an index and a
// search index, and a file beside html.
func scratchDocsTree(t *testing.T) string {
	t.Helper()
	docs := t.TempDir()
	files := map[string]string{
		"requirements.txt":           srctest.Read(t, "docs/requirements.txt"),
		"_build/html/index.html":     "<html>the tracked site</html>\n",
		"_build/html/searchindex.js": "Search.setIndex({\"tracked\": true})\n",
		"_build/html/stale.html":     "a page the build no longer makes\n",
		"_build/keep.txt":            "beside the tracked tree\n",
	}
	for rel, body := range files {
		p := filepath.Join(docs, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return docs
}

// treeOf is every file and directory under dir, with each file's bytes.
func treeOf(t *testing.T, dir string) map[string]string {
	t.Helper()
	tree := map[string]string{}
	if err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		if d.IsDir() {
			tree[rel+"/"] = ""
			return nil
		}
		b, err := os.ReadFile(p)
		tree[rel] = string(b)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return tree
}

// wantRefused: the script exited 1, said what it refused for, and left the
// scratch tree exactly as it was (no file changed, none added or removed).
func wantRefused(t *testing.T, out string, err error, docs string, before map[string]string, says ...string) {
	t.Helper()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("want exit status 1, got %v:\n%s", err, out)
	}
	for _, s := range append(says, "nothing was changed") {
		if !strings.Contains(out, s) {
			t.Errorf("the refusal does not say %q:\n%s", s, out)
		}
	}
	if after := treeOf(t, docs); !maps.Equal(before, after) {
		t.Errorf("a refused build changed the docs tree:\nbefore %q\nafter  %q", before, after)
	}
}

// writeExecutable writes a file of the scratch tree, executable (a stand-in
// for a tool, or a source file, which the mode does not change).
func writeExecutable(t *testing.T, p, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
}

func TestBuildDocsRefusesWithoutSphinx(t *testing.T) {
	docs := scratchDocsTree(t)
	before := treeOf(t, docs)
	venv := t.TempDir() // a virtualenv with nothing in it
	out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
	wantRefused(t, out, err, docs, before, "sphinx-build is not installed", venv+"/bin", "pip\" install -r")
}

func TestBuildDocsRefusesASphinxAtAnotherVersion(t *testing.T) {
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	if pins["sphinx"] == "" || pins["sphinx"] == "8.2.3" {
		t.Fatalf("the test's other version must differ from the sphinx pin %q", pins["sphinx"])
	}
	docs := scratchDocsTree(t)
	before := treeOf(t, docs)
	venv := t.TempDir()
	writeExecutable(t, filepath.Join(venv, "bin", "sphinx-build"), "#!/bin/sh\necho 'sphinx-build 8.2.3'\n")
	out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
	wantRefused(t, out, err, docs, before, "is Sphinx 8.2.3", "pins sphinx=="+pins["sphinx"])
}

// The packages: each pin is checked through the Python that runs
// sphinx-build. Here that Python sees no site-packages but a directory
// holding one pinned package at another version, so every pin is named:
// that one with both versions, the rest as not installed.
func TestBuildDocsRefusesAToolchainOffItsPins(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	docs := scratchDocsTree(t)
	before := treeOf(t, docs)
	venv := t.TempDir()
	writeExecutable(t, filepath.Join(venv, "bin", "sphinx-build"), "#!/bin/sh\necho 'sphinx-build "+pins["sphinx"]+"'\n")
	site := t.TempDir()
	writeExecutable(t, filepath.Join(site, "myst_parser-0.0.1.dist-info", "METADATA"), "Metadata-Version: 2.1\nName: myst-parser\nVersion: 0.0.1\n")
	// The sphinx-build above names no Python on its first line, so the
	// script takes the python beside it: this stand-in, which sees no
	// site-packages, only that directory (the script removes PYTHONPATH
	// from its own environment; the stand-in sets it for itself).
	writeExecutable(t, filepath.Join(venv, "bin", "python"), "#!/bin/sh\nPYTHONPATH='"+site+"' exec '"+python+"' -S \"$@\"\n")
	out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
	for _, name := range docsToolchain {
		if name != "myst-parser" && !strings.Contains(strings.ToLower(out), name+"=="+pins[name]+" is not installed") {
			t.Errorf("the refusal does not name %s==%s as not installed:\n%s", name, pins[name], out)
		}
	}
	wantRefused(t, out, err, docs, before, "does not match", "myst-parser=="+pins["myst-parser"]+" is pinned, 0.0.1 is installed")
}

// The happy path, where the pinned Sphinx is installed (the operator's
// virtualenv, AVELOXIS_DOCS_VENV or ~/.cache/aveloxis/docsvenv): the site
// is replaced whole by a build from nothing, with no doctree cache or
// bytecode in it or in the source tree, the file beside it is kept, and
// nothing of the build is left behind. Then a build that warns (-W) is
// refused and the new site stays as it was.
func TestBuildDocsReplacesTheSiteOnlyAfterACleanBuild(t *testing.T) {
	venv := os.Getenv("AVELOXIS_DOCS_VENV")
	if venv == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		venv = filepath.Join(home, ".cache", "aveloxis", "docsvenv")
	}
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	probe := exec.Command(filepath.Join(venv, "bin", "sphinx-build"), "--version")
	probe.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1") // the toolchain is not this test's to write into
	got, err := probe.Output()
	if err != nil || strings.TrimSpace(string(got)) != "sphinx-build "+pins["sphinx"] {
		t.Skipf("the pinned Sphinx %s is not installed in %s (%q, %v)", pins["sphinx"], venv, got, err)
	}
	docs := scratchDocsTree(t)
	writeExecutable(t, filepath.Join(docs, "conf.py"), "import os, sys\nsys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '_ext'))\nproject = 'build-docs test'\nextensions = ['myst_parser', 'tiny']\nexclude_patterns = ['_build']\n")
	writeExecutable(t, filepath.Join(docs, "_ext", "tiny.py"), "def setup(app):\n    return {'parallel_read_safe': True}\n")
	writeExecutable(t, filepath.Join(docs, "index.md"), "# A page\n\nThe build-docs test's one page.\n")

	out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
	if err != nil {
		t.Fatalf("a clean build with the pinned toolchain failed: %v\n%s", err, out)
	}
	tree := treeOf(t, docs)
	if !strings.Contains(tree["_build/html/index.html"], "The build-docs test") {
		t.Errorf("the site's index is not the new build's:\n%.300s", tree["_build/html/index.html"])
	}
	if s := tree["_build/html/searchindex.js"]; s == "" || strings.Contains(s, `"tracked"`) {
		t.Errorf("the search index is missing or the old one: %.200q", s)
	}
	if tree["_build/keep.txt"] != "beside the tracked tree\n" {
		t.Error("the file beside the site was changed or removed")
	}
	for rel := range tree {
		switch {
		case rel == "_build/html/stale.html":
			t.Error("a page of the old site that the build does not make survived the swap")
		case strings.Contains(rel, ".doctrees") || strings.HasSuffix(rel, ".pickle") || strings.HasSuffix(rel, ".doctree"):
			t.Errorf("the doctree cache is in the tree: %s", rel)
		case strings.Contains(rel, "__pycache__") || strings.HasSuffix(rel, ".pyc"):
			t.Errorf("bytecode was written into the tree: %s", rel)
		case strings.HasPrefix(rel, "_build/.html-build."):
			t.Errorf("the build directory was left behind: %s", rel)
		case strings.HasPrefix(rel, "_build/.build-docs.lock"):
			t.Errorf("the run's lock was left behind: %s", rel)
		}
	}

	// A build that warns: refused, and the site just built stays whole.
	writeExecutable(t, filepath.Join(docs, "index.md"), "# A page\n\nSee {doc}`no-such-page`.\n")
	before := treeOf(t, docs)
	out, err = buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
	wantRefused(t, out, err, docs, before, "the build failed", "no-such-page")
}

func TestBuildDocsScriptIsExecutableAndParses(t *testing.T) {
	p := filepath.Join(srctest.Root(t), "scripts", "build-docs.sh")
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Errorf("scripts/build-docs.sh is not executable (mode %v); run: git update-index --chmod=+x scripts/build-docs.sh", info.Mode())
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not installed")
	}
	if out, err := exec.Command(bash, "-n", p).CombinedOutput(); err != nil {
		t.Errorf("bash -n scripts/build-docs.sh: %v\n%s", err, out)
	}
}

// TestReadmeDocsRecipeRunsTheScript: README's "Build docs" recipe builds
// through the script and no longer deletes the tracked search index before
// a build that may not finish.
func TestReadmeDocsRecipeRunsTheScript(t *testing.T) {
	fences, err := sectionShellFences(srctest.Read(t, "README.md"), "# Build docs")
	if err != nil {
		t.Fatal(err)
	}
	runs := 0
	for _, fence := range fences {
		for _, line := range fence {
			if strings.Contains(line, "searchindex.js") || strings.Contains(line, "sphinx-build") {
				t.Errorf("README's \"Build docs\" recipe runs %q itself: the script checks the toolchain and swaps the site in only after a clean build", line)
			}
			if strings.Contains(line, "scripts/build-docs.sh") {
				runs++
			}
		}
	}
	if runs == 0 {
		t.Errorf("README's \"Build docs\" recipe does not run scripts/build-docs.sh (examined %d fences)", len(fences))
	}
}

// writeDistInfos writes into dir a dist-info folder for each package at its
// version, which is all importlib.metadata reads.
func writeDistInfos(t *testing.T, dir string, versions map[string]string) {
	t.Helper()
	for name, version := range versions {
		folder := strings.ReplaceAll(name, "-", "_") + "-" + version + ".dist-info"
		writeExecutable(t, filepath.Join(dir, folder, "METADATA"), "Metadata-Version: 2.1\nName: "+name+"\nVersion: "+version+"\n")
	}
}

// pinnedVenv is a real virtualenv (python3 -m venv, without pip) standing in
// for the docs toolchain. With pinned, its site-packages hold every
// docs/requirements.txt pin at the pinned version (as dist-info folders);
// without, nothing. Its sphinx-build is a Python program of the virtualenv,
// whose first line names the virtualenv's python3, as pip writes it:
// --version prints the pinned Sphinx, and a build makes the output directory
// (its last argument) with an index.html saying what the build's Python saw
// (the sphinx-rtd-theme version and PYTHONPATH) and a search index.
func pinnedVenv(t *testing.T, pinned bool) string {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	venv := t.TempDir()
	mk := exec.Command(python, "-m", "venv", "--without-pip", venv)
	mk.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1")
	if out, err := mk.CombinedOutput(); err != nil {
		t.Skipf("python3's venv module is not installed: %v\n%s", err, out)
	}
	vpy := filepath.Join(venv, "bin", "python3")
	if pinned {
		q := exec.Command(vpy, "-c", "import sysconfig; print(sysconfig.get_path('purelib'))")
		q.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1")
		purelib, err := q.Output()
		if err != nil {
			t.Fatalf("the virtualenv's site-packages: %v", err)
		}
		writeDistInfos(t, strings.TrimSpace(string(purelib)), pins)
	}
	writeExecutable(t, filepath.Join(venv, "bin", "sphinx-build"), "#!"+vpy+`
import importlib.metadata as md, os, sys
if sys.argv[1:] == ["--version"]:
    print("sphinx-build `+pins["sphinx"]+`")
    sys.exit(0)
out = sys.argv[-1]
os.makedirs(out)
with open(os.path.join(out, "index.html"), "w") as f:
    f.write("built; sphinx-rtd-theme %s; PYTHONPATH %r\n" % (md.version("sphinx-rtd-theme"), os.environ.get("PYTHONPATH")))
with open(os.path.join(out, "searchindex.js"), "w") as f:
    f.write("Search.setIndex({})\n")
`)
	return venv
}

// D2 (review of 0.29.305): the pins are checked in the Python that runs
// sphinx-build, the one the first line of the resolved script names. A
// python3 beside the sphinx-build that was found was preferred, and
// Homebrew's layout is exactly that: a link into the toolchain's own
// virtualenv, from a bin/ that holds another python3. A correct toolchain
// was refused; the other way round, a wrong one passed.
func TestBuildDocsChecksThePinsInThePythonThatRunsSphinx(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	// linkedBeside is a bin/ holding a link to venv's sphinx-build and a
	// python3 that is not venv's: one that sees only site (none: nothing).
	linkedBeside := func(t *testing.T, venv, site string) string {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "bin"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(venv, "bin", "sphinx-build"), filepath.Join(dir, "bin", "sphinx-build")); err != nil {
			t.Fatal(err)
		}
		writeExecutable(t, filepath.Join(dir, "bin", "python3"), "#!/bin/sh\nPYTHONPATH='"+site+"' exec '"+python+"' -S \"$@\"\n")
		return dir
	}

	t.Run("the toolchain at its pins, beside a python3 that has none of them", func(t *testing.T) {
		venv := pinnedVenv(t, true)
		linked := linkedBeside(t, venv, t.TempDir())
		docs := scratchDocsTree(t)
		out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+linked)
		if err != nil {
			t.Fatalf("a toolchain at its pins, found through a link beside another python3, was refused: %v\n%s", err, out)
		}
		if got := treeOf(t, docs)["_build/html/index.html"]; !strings.HasPrefix(got, "built;") {
			t.Errorf("the site is not the new build's: %q", got)
		}
	})

	t.Run("a toolchain off its pins, beside a python3 that has them all", func(t *testing.T) {
		bare := pinnedVenv(t, false)
		site := t.TempDir()
		writeDistInfos(t, site, pins)
		linked := linkedBeside(t, bare, site)
		docs := scratchDocsTree(t)
		before := treeOf(t, docs)
		out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+linked)
		wantRefused(t, out, err, docs, before, "the docs toolchain ("+filepath.Join(bare, "bin", "python3")+") does not match", "sphinx=="+pins["sphinx"]+" is not installed")
	})

	// Not a link: a sphinx-build whose first line names a Python in another
	// directory (pip install --user writes that), beside a python3 that is
	// not it. The first line is read before any python3 beside the script.
	t.Run("a first line naming a Python elsewhere, beside a python3 that has none of the pins", func(t *testing.T) {
		venv := pinnedVenv(t, true)
		dir := t.TempDir()
		program, err := os.ReadFile(filepath.Join(venv, "bin", "sphinx-build"))
		if err != nil {
			t.Fatal(err)
		}
		writeExecutable(t, filepath.Join(dir, "bin", "sphinx-build"), string(program))
		writeExecutable(t, filepath.Join(dir, "bin", "python3"), "#!/bin/sh\nexec '"+python+"' -S \"$@\"\n")
		docs := scratchDocsTree(t)
		out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+dir)
		if err != nil {
			t.Fatalf("a sphinx-build whose own Python is at the pins was refused for the python3 beside it: %v\n%s", err, out)
		}
	})

	// A first line that names no Python (a relocatable virtualenv's
	// #!/bin/sh launcher runs the python3 beside the resolved script): the
	// python3 taken is the one beside the file the link resolves to, not
	// the one beside the link.
	t.Run("a launcher with no Python on its first line, linked from beside another python3", func(t *testing.T) {
		site := t.TempDir()
		writeDistInfos(t, site, pins)
		target := t.TempDir()
		writeExecutable(t, filepath.Join(target, "bin", "sphinx-build"), "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'sphinx-build "+pins["sphinx"]+"'; exit 0; fi\nfor a; do last=$a; done\nmkdir -p \"$last\" && echo 'built; launcher' >\"$last/index.html\"\n")
		writeExecutable(t, filepath.Join(target, "bin", "python3"), "#!/bin/sh\nPYTHONPATH='"+site+"' exec '"+python+"' -S \"$@\"\n")
		linked := t.TempDir()
		if err := os.MkdirAll(filepath.Join(linked, "bin"), 0o755); err != nil {
			t.Fatal(err)
		}
		// A relative link, as a package manager writes one.
		rel, err := filepath.Rel(filepath.Join(linked, "bin"), filepath.Join(target, "bin", "sphinx-build"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(rel, filepath.Join(linked, "bin", "sphinx-build")); err != nil {
			t.Fatal(err)
		}
		writeExecutable(t, filepath.Join(linked, "bin", "python3"), "#!/bin/sh\nexec '"+python+"' -S \"$@\"\n")
		docs := scratchDocsTree(t)
		out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+linked)
		if err != nil {
			t.Fatalf("a linked launcher whose own python3 is at the pins was refused for the python3 beside the link: %v\n%s", err, out)
		}
		if got := treeOf(t, docs)["_build/html/index.html"]; got != "built; launcher\n" {
			t.Errorf("the site is not the new build's: %q", got)
		}
	})
}

// D3 (review of 0.29.305): the pin check and the build see one Python
// environment. The check ran isolated (python -I) and the build did not, so
// a PYTHONPATH holding another version of a pinned package passed the check
// and the build ran with it. The script now removes PYTHONPATH (and
// PYTHONHOME, PYTHONUSERBASE, the user site) for both, and the check runs
// with -P, so the current directory, which "python -c" otherwise puts first
// on its path and the build does not, is not seen either. Both shadows here
// hold sphinx-rtd-theme at another version: the build ignores them and runs
// at the pins (it is not refused).
func TestBuildDocsChecksAndBuildsInOneEnvironment(t *testing.T) {
	venv := pinnedVenv(t, true)
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	const other = "9.9.9"
	if pins["sphinx-rtd-theme"] == "" || pins["sphinx-rtd-theme"] == other {
		t.Fatalf("the shadow's version must differ from the sphinx-rtd-theme pin %q", pins["sphinx-rtd-theme"])
	}
	shadow := t.TempDir()
	writeDistInfos(t, shadow, map[string]string{"sphinx-rtd-theme": other})
	docs := scratchDocsTree(t)
	cmd := buildDocsCmd(t, nil, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv, "PYTHONPATH="+shadow)
	cmd.Dir = shadow
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("a build with a shadow on PYTHONPATH and in the current directory: %v\n%s", err, out)
	}
	want := "built; sphinx-rtd-theme " + pins["sphinx-rtd-theme"] + "; PYTHONPATH None\n"
	if got := treeOf(t, docs)["_build/html/index.html"]; got != want {
		t.Errorf("the build ran in another environment than the check's:\n got %q\nwant %q", got, want)
	}
}

// mvShim is the script's mv with the tests' hooks, set by variables. The
// first rename moves the site aside ($2 ends in /previous), the second moves
// the new tree in ($1 ends in /html, $2 in /_build/html), the restore moves
// the site back ($1 ends in /previous). MV_FAIL_INSTALL fails the second,
// MV_FAIL_RESTORE the restore. After the first: MV_INTERLOPER makes a site
// there (another writer), and MV_MARK is made, then the shim waits for
// MV_GO.
func mvShim(t *testing.T) string {
	t.Helper()
	tool := func(name string) string {
		p, err := exec.LookPath(name)
		if err != nil {
			t.Fatalf("%s is not on PATH: the mv shim needs it", name)
		}
		return p
	}
	return `#!/bin/sh
case "$1" in
*/previous) [ -n "$MV_FAIL_RESTORE" ] && { echo "mv: the test fails the restore" >&2; exit 1; } ;;
*/html) case "$2" in */_build/html) [ -n "$MV_FAIL_INSTALL" ] && { echo "mv: the test fails the swap" >&2; exit 1; } ;; esac ;;
esac
'` + tool("mv") + `' "$@" || exit
case "$2" in
*/previous)
	if [ -n "$MV_INTERLOPER" ]; then
		'` + tool("mkdir") + `' "$MV_INTERLOPER" || exit
		echo "another writer's site" >"$MV_INTERLOPER/index.html"
	fi
	if [ -n "$MV_MARK" ]; then
		: >"$MV_MARK"
		n=0
		while [ ! -e "$MV_GO" ]; do
			n=$((n + 1))
			[ "$n" -gt 600 ] && exit 1
			'` + tool("sleep") + `' 0.05
		done
	fi
	;;
esac
`
}

// pausedBuild is a run of the script stopped between its two renames: the
// site is aside and the new tree not yet in.
type pausedBuild struct {
	cmd  *exec.Cmd
	out  *bytes.Buffer
	done chan error
	goOn string
}

// startPausedBuild starts the script with the mv shim and returns once the
// run has moved the site aside; resume lets it go on.
func startPausedBuild(t *testing.T, env ...string) *pausedBuild {
	t.Helper()
	marks := t.TempDir()
	mark := filepath.Join(marks, "moved-aside")
	p := &pausedBuild{out: &bytes.Buffer{}, done: make(chan error, 1), goOn: filepath.Join(marks, "go-on")}
	p.cmd = buildDocsCmd(t, map[string]string{"mv": mvShim(t)}, append(env, "MV_MARK="+mark, "MV_GO="+p.goOn)...)
	p.cmd.Stdout, p.cmd.Stderr = p.out, p.out
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.done <- p.cmd.Wait() }()
	t.Cleanup(func() {
		// A test that stopped early still lets the run end.
		_ = os.WriteFile(p.goOn, nil, 0o644)
		select {
		case <-p.done:
		case <-time.After(30 * time.Second):
			_ = p.cmd.Process.Kill()
		}
	})
	for deadline := time.Now().Add(30 * time.Second); ; {
		if _, err := os.Stat(mark); err == nil {
			return p
		}
		select {
		case err := <-p.done:
			p.done <- err
			t.Fatalf("the run ended before it moved the site aside: %v\n%s", err, p.out)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run did not move the site aside in 30 s:\n%s", p.out)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// resume lets the run go on and returns its output and error.
func (p *pausedBuild) resume(t *testing.T) (string, error) {
	t.Helper()
	if err := os.WriteFile(p.goOn, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	err := <-p.done
	p.done <- err // for the cleanup
	return p.out.String(), err
}

// D1 (review of 0.29.305): two runs at once nested the site inside itself
// and both succeeded. Between the first run's two renames there was no
// docs/_build/html; the second run moved its own in, and the first one's
// second rename then moved its tree INTO that one (docs/_build/html/html).
// A run holds docs/_build/.build-docs.lock from before its build to its end,
// and a second run refuses while it does, leaving the lock to its holder.
func TestBuildDocsRunsOneAtATime(t *testing.T) {
	venv := pinnedVenv(t, true)
	docs := scratchDocsTree(t)
	env := []string{"AVELOXIS_DOCS_DIR=" + docs, "AVELOXIS_DOCS_VENV=" + venv}
	first := startPausedBuild(t, env...)
	before := treeOf(t, docs)

	out, err := buildDocsRun(t, env...)
	lock := filepath.Join(docs, "_build", ".build-docs.lock")
	wantRefused(t, out, err, docs, before, "another build-docs run is going", lock)
	if info, err := os.Stat(lock); err != nil || !info.IsDir() {
		t.Errorf("the refused run removed the lock the first run holds (%v)", err)
	}

	if out, err := first.resume(t); err != nil {
		t.Fatalf("the first run: %v\n%s", err, out)
	}
	tree := treeOf(t, docs)
	if !strings.HasPrefix(tree["_build/html/index.html"], "built;") {
		t.Errorf("the site is not the first run's build: %q", tree["_build/html/index.html"])
	}
	if tree["_build/keep.txt"] != "beside the tracked tree\n" {
		t.Error("the file beside the site was changed or removed")
	}
	for rel := range tree {
		if strings.HasPrefix(rel, "_build/html/html") || strings.HasPrefix(rel, "_build/.html-build.") || strings.HasPrefix(rel, "_build/.build-docs.lock") {
			t.Errorf("left in the docs tree after both runs: %s", rel)
		}
	}
}

// D5 (review of 0.29.305): the restore paths. When the second rename fails,
// the previous site is put back byte for byte, and nothing of the run is
// left (no .html-build.*, no lock). Before this test the restore ran only
// in the happy path, which skips where the pinned Sphinx is not installed.
func TestBuildDocsPutsThePreviousSiteBackWhenTheSwapFails(t *testing.T) {
	venv := pinnedVenv(t, true)
	docs := scratchDocsTree(t)
	before := treeOf(t, docs)
	out, err := buildDocsCmd(t, map[string]string{"mv": mvShim(t)},
		"AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv, "MV_FAIL_INSTALL=1").CombinedOutput()
	wantRefused(t, string(out), err, docs, before, "the new tree could not be moved into place")
}

// The smaller items of D5 (review of 0.29.305): when the previous site
// cannot be put back, the script does not say "nothing was changed"; it
// keeps the site where it is and says where (it deleted it before, with
// the build directory); a run stopped between the renames says it was
// stopped, and what was left; and a site something else put in place
// between the renames is neither overwritten nor nested into.
func TestBuildDocsSaysWhereThePreviousSiteIsWhenItCannotBePutBack(t *testing.T) {
	// kept is the previous site's one copy under _build/.html-build.*/previous:
	// byte for byte the site before the run, and named in out.
	kept := func(t *testing.T, docs string, site map[string]string, out string) {
		t.Helper()
		found, err := filepath.Glob(filepath.Join(docs, "_build", ".html-build.*", "previous"))
		if err != nil || len(found) != 1 {
			t.Fatalf("want the previous site in one _build/.html-build.*/previous, found %q (%v):\n%s", found, err, out)
		}
		if got := treeOf(t, found[0]); !maps.Equal(got, site) {
			t.Errorf("the previous site kept at %s is not the site before the run:\n got %q\nwant %q", found[0], got, site)
		}
		if !strings.Contains(out, "it is at "+found[0]) {
			t.Errorf("the output does not say the previous site is at %s:\n%s", found[0], out)
		}
		if strings.Contains(out, "nothing was changed") {
			t.Errorf("the output says nothing was changed, with the site moved:\n%s", out)
		}
		if _, err := os.Stat(filepath.Join(docs, "_build", ".build-docs.lock")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the run's lock was left behind (%v)", err)
		}
	}
	exit := func(t *testing.T, err error, out string, want int) {
		t.Helper()
		var e *exec.ExitError
		if !errors.As(err, &e) || e.ExitCode() != want {
			t.Fatalf("want exit status %d, got %v:\n%s", want, err, out)
		}
	}

	t.Run("the swap and the restore both fail", func(t *testing.T) {
		venv := pinnedVenv(t, true)
		docs := scratchDocsTree(t)
		site := treeOf(t, filepath.Join(docs, "_build", "html"))
		b, err := buildDocsCmd(t, map[string]string{"mv": mvShim(t)},
			"AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv, "MV_FAIL_INSTALL=1", "MV_FAIL_RESTORE=1").CombinedOutput()
		out := string(b)
		exit(t, err, out, 1)
		kept(t, docs, site, out)
		if _, err := os.Stat(filepath.Join(docs, "_build", "html")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("want no site in place after both renames failed (%v)", err)
		}
	})

	t.Run("something else put a site in place between the renames", func(t *testing.T) {
		venv := pinnedVenv(t, true)
		docs := scratchDocsTree(t)
		site := treeOf(t, filepath.Join(docs, "_build", "html"))
		b, err := buildDocsCmd(t, map[string]string{"mv": mvShim(t)},
			"AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv, "MV_INTERLOPER="+filepath.Join(docs, "_build", "html")).CombinedOutput()
		out := string(b)
		exit(t, err, out, 1)
		if !strings.Contains(out, "something put a new") {
			t.Errorf("the refusal does not say a site was put in place under it:\n%s", out)
		}
		kept(t, docs, site, out)
		if got := treeOf(t, filepath.Join(docs, "_build", "html")); !maps.Equal(got, map[string]string{"./": "", "index.html": "another writer's site\n"}) {
			t.Errorf("the other writer's site was changed (the build nested into it?): %q", got)
		}
	})

	t.Run("stopped between the renames", func(t *testing.T) {
		venv := pinnedVenv(t, true)
		docs := scratchDocsTree(t)
		before := treeOf(t, docs)
		run := startPausedBuild(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
		// The run's own bash, which this test started: it runs its trap
		// once the shim it waits for returns.
		if err := run.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		out, err := run.resume(t)
		exit(t, err, out, 130)
		if !strings.Contains(out, "stopped; nothing was changed") {
			t.Errorf("a run stopped between the renames does not say it put the site back:\n%s", out)
		}
		if after := treeOf(t, docs); !maps.Equal(before, after) {
			t.Errorf("a run stopped between the renames changed the docs tree:\nbefore %q\nafter  %q", before, after)
		}
	})

	t.Run("stopped between the renames, with a site put in place meanwhile", func(t *testing.T) {
		venv := pinnedVenv(t, true)
		docs := scratchDocsTree(t)
		site := treeOf(t, filepath.Join(docs, "_build", "html"))
		run := startPausedBuild(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv, "MV_INTERLOPER="+filepath.Join(docs, "_build", "html"))
		if err := run.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		out, err := run.resume(t)
		exit(t, err, out, 130)
		kept(t, docs, site, out)
	})
}

// pathDir is the directory buildDocsCmd put on the command's PATH.
func pathDir(t *testing.T, cmd *exec.Cmd) string {
	t.Helper()
	for _, kv := range cmd.Env {
		if dir, ok := strings.CutPrefix(kv, "PATH="); ok {
			return dir
		}
	}
	t.Fatal("the command has no PATH")
	return ""
}

// standInPython is a python3 stand-in: the test machine's python3, seeing
// no site-packages, only site (where writeDistInfos puts the pins it is to
// see), and no PYTHONPATH but that.
func standInPython(t *testing.T, site string) string {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}
	return "#!/bin/sh\nPYTHONPATH='" + site + "' exec '" + python + "' -S \"$@\"\n"
}

// launcherToolchain is a toolchain whose sphinx-build is a #!/bin/sh
// launcher (a first line that names no Python) beside python, a stand-in
// for the python3 that runs it. The launcher prints the pinned Sphinx for
// --version; a build runs build, a shell body with $out its output
// directory.
func launcherToolchain(t *testing.T, python, build string) string {
	t.Helper()
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	dir := t.TempDir()
	writeExecutable(t, filepath.Join(dir, "bin", "sphinx-build"), "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'sphinx-build "+pins["sphinx"]+"'; exit 0; fi\nfor out; do :; done\n"+build+"\n")
	writeExecutable(t, filepath.Join(dir, "bin", "python3"), python)
	return dir
}

// pinsSite is a directory holding every pin of docs/requirements.txt at
// its pinned version, as dist-info folders.
func pinsSite(t *testing.T) string {
	t.Helper()
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	site := t.TempDir()
	writeDistInfos(t, site, pins)
	return site
}

// B1 (review of 0.29.306): cleanup ran under set -e, so a removal that
// failed ended it there, before the lock was removed and before any
// message. A build that fails and leaves a directory rm cannot empty (one
// it made read-only) is the plain case: the run says what it could not
// remove and how to, and its lock is gone.
func TestBuildDocsRemovesItsLockWhenItsBuildDirectoryCannotBeRemoved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: a read-only directory does not stop rm")
	}
	chmod, err := exec.LookPath("chmod")
	if err != nil {
		t.Skip("chmod not installed")
	}
	docs := scratchDocsTree(t)
	site := treeOf(t, filepath.Join(docs, "_build", "html"))
	// After the run, so that the scratch tree can be removed.
	t.Cleanup(func() {
		_ = filepath.WalkDir(docs, func(p string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(p, 0o755)
			}
			return nil
		})
	})
	venv := launcherToolchain(t, standInPython(t, pinsSite(t)),
		"mkdir -p \"$out/locked\" && : >\"$out/locked/page.html\" && '"+chmod+"' 555 \"$out/locked\"\nexit 1")
	b, err := buildDocsCmd(t, nil, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv).CombinedOutput()
	out := string(b)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("want exit status 1, got %v:\n%s", err, out)
	}
	found, _ := filepath.Glob(filepath.Join(docs, "_build", ".html-build.*"))
	if len(found) != 1 {
		t.Fatalf("want the one build directory rm could not remove, found %q:\n%s", found, out)
	}
	if !strings.Contains(out, "could not remove this run's build directory "+found[0]) || !strings.Contains(out, "rm -rf \""+found[0]+"\"") {
		t.Errorf("the run does not say it could not remove %s, and how to:\n%s", found[0], out)
	}
	if !strings.Contains(out, "refused;") || strings.Contains(out, "nothing was changed") {
		t.Errorf("want the refusal said, without \"nothing was changed\" (the build directory is left):\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(docs, "_build", ".build-docs.lock")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the run's lock was left behind (%v):\n%s", err, out)
	}
	if got := treeOf(t, filepath.Join(docs, "_build", "html")); !maps.Equal(got, site) {
		t.Errorf("the site changed: %q", got)
	}
}

// rmShim is the script's rm, which, when it is to remove a build directory
// (.html-build.*), makes RM_MARK and waits for RM_GO first.
func rmShim(t *testing.T) string {
	t.Helper()
	tool := func(name string) string {
		p, err := exec.LookPath(name)
		if err != nil {
			t.Fatalf("%s is not on PATH: the rm shim needs it", name)
		}
		return p
	}
	return `#!/bin/sh
case "$*" in
*/.html-build.*)
	if [ -n "$RM_MARK" ]; then
		: >"$RM_MARK"
		n=0
		while [ ! -e "$RM_GO" ]; do
			n=$((n + 1))
			[ "$n" -gt 600 ] && exit 1
			'` + tool("sleep") + `' 0.05
		done
	fi
	;;
esac
exec '` + tool("rm") + `' "$@"
`
}

// B1 (review of 0.29.306): a second signal while the run cleans up ended
// the cleanup there (its trap ran "exit 130" inside it), leaving the lock
// and the build directory. The cleanup ignores signals now. Here the build
// fails, the cleanup's rm of the build directory waits, and the run is sent
// SIGTERM then: it ends as the refusal it was, with nothing left.
func TestBuildDocsFinishesItsCleanupWhenSignalledDuringIt(t *testing.T) {
	docs := scratchDocsTree(t)
	before := treeOf(t, docs)
	venv := launcherToolchain(t, standInPython(t, pinsSite(t)), "mkdir -p \"$out\"\nexit 1")
	marks := t.TempDir()
	mark, goOn := filepath.Join(marks, "cleaning"), filepath.Join(marks, "go-on")
	cmd := buildDocsCmd(t, map[string]string{"rm": rmShim(t)},
		"AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv, "RM_MARK="+mark, "RM_GO="+goOn)
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = os.WriteFile(goOn, nil, 0o644)
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
		}
	})
	for deadline := time.Now().Add(30 * time.Second); ; {
		if _, err := os.Stat(mark); err == nil {
			break
		}
		select {
		case err := <-done:
			done <- err
			t.Fatalf("the run ended before its cleanup removed the build directory: %v\n%s", err, &buf)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run did not reach its cleanup in 30 s:\n%s", &buf)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The run's own bash, which this test started; the rm it waits for is
	// not signalled.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(goOn, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	err := <-done
	done <- err
	wantRefused(t, buf.String(), err, docs, before, "the build failed")
}

// B2 and B3 (review of 0.29.306): the Python of a first line that runs one
// through env is the one env finds, so the pins are checked in it, not in a
// python3 beside the script; a first line that names a program that is not
// a Python (a wrapper, #!/usr/bin/env bash) never has the check run under
// that program.
func TestBuildDocsChecksThePinsInThePythonEnvFinds(t *testing.T) {
	if _, err := os.Stat("/usr/bin/env"); err != nil {
		t.Skip("/usr/bin/env is not installed on this machine")
	}
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	// envToolchain is a sphinx-build whose first line is firstLine, a
	// Python program (--version prints the pinned Sphinx; a build writes
	// the rtd theme's version it saw), beside a python3 that sees beside.
	// With ran set, the program makes that file whenever it runs (its
	// --version first): a refusal that leaves no such file was made before
	// anything ran through the first line.
	envToolchain := func(t *testing.T, firstLine, beside, ran string) string {
		dir := t.TempDir()
		mark := ""
		if ran != "" {
			mark = "\nopen(" + strconv.Quote(ran) + ", \"a\").close()"
		}
		writeExecutable(t, filepath.Join(dir, "bin", "sphinx-build"), firstLine+mark+`
import importlib.metadata as md, os, sys
if sys.argv[1:] == ["--version"]:
    print("sphinx-build `+pins["sphinx"]+`")
    sys.exit(0)
out = sys.argv[-1]
os.makedirs(out)
with open(os.path.join(out, "index.html"), "w") as f:
    f.write("built; sphinx-rtd-theme %s\n" % md.version("sphinx-rtd-theme"))
`)
		writeExecutable(t, filepath.Join(dir, "bin", "python3"), standInPython(t, beside))
		return dir
	}

	t.Run("the python3 on PATH has none of the pins, the one beside has them all", func(t *testing.T) {
		venv := envToolchain(t, "#!/usr/bin/env python3", pinsSite(t), "")
		docs := scratchDocsTree(t)
		before := treeOf(t, docs)
		cmd := buildDocsCmd(t, map[string]string{"python3": standInPython(t, t.TempDir())}, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
		out, err := cmd.CombinedOutput()
		wantRefused(t, string(out), err, docs, before, "the docs toolchain ("+filepath.Join(pathDir(t, cmd), "python3")+") does not match", "sphinx=="+pins["sphinx"]+" is not installed")
	})

	t.Run("the python3 on PATH has the pins, the one beside has none", func(t *testing.T) {
		venv := envToolchain(t, "#!/usr/bin/env python3", t.TempDir(), "")
		docs := scratchDocsTree(t)
		out, err := buildDocsCmd(t, map[string]string{"python3": standInPython(t, pinsSite(t))}, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv).CombinedOutput()
		if err != nil {
			t.Fatalf("a toolchain whose env-found python3 is at the pins was refused: %v\n%s", err, out)
		}
		if got, want := treeOf(t, docs)["_build/html/index.html"], "built; sphinx-rtd-theme "+pins["sphinx-rtd-theme"]+"\n"; got != want {
			t.Errorf("the site is not the new build's: %q, want %q", got, want)
		}
	})

	// env's own settings, read as env reads them: the program after its
	// options and NAME=value settings, looked up on the PATH env would use;
	// the settings apply to the check as to the build. Each Python here
	// sees none of the pins, so the refusal names the one the check ran in.
	//
	// Every first line here has more than one word after env, so each is in
	// the -S form, the one form macOS and Linux read alike (0.29.308; CI
	// runs these on ubuntu-latest, GNU coreutils 9.x):
	//
	//   - macOS's kernel splits the first line at spaces and tabs (man env,
	//     "Use in shell-scripts"), so BSD env is given -S and then each word
	//     as its own argument. Its -S takes the next argument as its string
	//     ("-S string") and processes the words it splits that string into
	//     "as separate arguments to the env utility": a word with no quote,
	//     backslash, $ or leading # splits into itself, and env goes on
	//     reading options from there, through the arguments that follow it
	//     (the probe of this round: -S -u NAME, -S -i PATH=..., -S - PATH=...,
	//     -S -v -- all read as without -S).
	//   - Linux's kernel passes everything after the interpreter as one
	//     argument, so GNU env is given "-S w1 w2 ...": getopt reads -S with
	//     the rest of that argument as its string. What this relies on is
	//     coreutils' documented -S (since 8.30): it splits the string at
	//     whitespace, by the same quote, backslash, ${NAME} and # rules
	//     (the script refuses a word that uses any of them), and the words
	//     are processed as if given on env's command line: options first
	//     (-i, -u NAME, -v, --, a lone - meaning -i), then NAME=value
	//     settings, then the program and its arguments, with the script's
	//     path and arguments after them. "#!/usr/bin/env -S perl -w -T" is
	//     the manual's own example of the form.
	//
	// So both hand env the same arguments: the per-case notes say what
	// each one is. Not run on a Linux host here; CI is the Linux run.
	t.Run("env's options and settings", func(t *testing.T) {
		elsewhere := t.TempDir()
		writeExecutable(t, filepath.Join(elsewhere, "python3"), standInPython(t, t.TempDir()))
		shadow := t.TempDir()
		writeDistInfos(t, shadow, map[string]string{"sphinx-rtd-theme": "9.9.9"})
		for _, c := range []struct {
			name, firstLine string
			// onPath: the python3 on PATH sees the pins (else none).
			onPath bool
			says   func(bin string) string
		}{
			// BSD: -S takes "python3", which ends the options; -s is
			// python3's. GNU: "python3 -s" splits into the same two words.
			{"-S and a flag", "#!/usr/bin/env -S python3 -s", false, func(bin string) string { return "(" + filepath.Join(bin, "python3") + ") does not match" }},
			// A -P after the program is the Python's (python -P), not
			// env's: BSD and GNU both stop reading options at python3.
			{"-S and a Python -P", "#!/usr/bin/env -S python3 -P", false, func(bin string) string { return "(" + filepath.Join(bin, "python3") + ") does not match" }},
			// BSD: -S takes "-u", read then as -u with PYTHONWARNINGS.
			// GNU: "-u PYTHONWARNINGS python3", the same three words.
			{"-u NAME", "#!/usr/bin/env -S -u PYTHONWARNINGS python3", false, func(bin string) string { return "(" + filepath.Join(bin, "python3") + ") does not match" }},
			// BSD: -S takes the setting, which ends the options; GNU
			// splits off the same setting. Both look python3 up on it.
			{"a PATH setting", "#!/usr/bin/env -S PATH=" + elsewhere + " python3", true, func(string) string { return "(" + filepath.Join(elsewhere, "python3") + ") does not match" }},
			{"a PYTHONPATH setting", "#!/usr/bin/env -S PYTHONPATH=" + shadow + " python3", true, func(string) string {
				return "sphinx-rtd-theme==" + pins["sphinx-rtd-theme"] + " is pinned, 9.9.9 is installed"
			}},
			// N2 (review of 0.29.307): what the script models, as env does.
			// With the environment cleared, or PATH removed, a PATH setting
			// says where env looks; -v and -- change nothing of it.
			// BSD: -S takes "-i", then the setting. GNU: -i, the setting.
			{"-i with a PATH setting", "#!/usr/bin/env -S -i PATH=" + elsewhere + " python3", true, func(string) string { return "(" + filepath.Join(elsewhere, "python3") + ") does not match" }},
			// BSD: -S takes "-", which ends getopt and clears the
			// environment. GNU: a lone - after the options "implies -i".
			{"- with a PATH setting", "#!/usr/bin/env -S - PATH=" + elsewhere + " python3", true, func(string) string { return "(" + filepath.Join(elsewhere, "python3") + ") does not match" }},
			// BSD: -S takes "-u", then PATH is its name. GNU: the same.
			{"-u PATH with a PATH setting", "#!/usr/bin/env -S -u PATH PATH=" + elsewhere + " python3", true, func(string) string { return "(" + filepath.Join(elsewhere, "python3") + ") does not match" }},
			// BSD: -S takes "-v" (verbose); -- ends the options. GNU: -v
			// is --debug (8.30), -- the same. Both say it on stderr only.
			{"-v and --", "#!/usr/bin/env -S -v -- python3", false, func(bin string) string { return "(" + filepath.Join(bin, "python3") + ") does not match" }},
		} {
			t.Run(c.name, func(t *testing.T) {
				venv := envToolchain(t, c.firstLine, pinsSite(t), "")
				onPath := t.TempDir()
				if c.onPath {
					onPath = pinsSite(t)
				}
				// The stand-in on PATH takes PYTHONPATH from its caller,
				// ahead of what it sees, as a Python does.
				python, err := exec.LookPath("python3")
				if err != nil {
					t.Skip("python3 not installed")
				}
				docs := scratchDocsTree(t)
				before := treeOf(t, docs)
				cmd := buildDocsCmd(t, map[string]string{"python3": "#!/bin/sh\nPYTHONPATH=\"${PYTHONPATH:+$PYTHONPATH:}" + onPath + "\" exec '" + python + "' -S \"$@\"\n"},
					"AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
				out, err := cmd.CombinedOutput()
				wantRefused(t, string(out), err, docs, before, c.says(pathDir(t, cmd)))
			})
		}
	})

	// refusedFirst runs a toolchain whose first line is firstLine, where
	// both the python3 beside the script and the one on PATH see every pin
	// (a check run in either would pass), and wants it refused, saying
	// says, before anything ran through that line: its sphinx-build never
	// ran (no --version, which a Linux env could fail with instead).
	refusedFirst := func(t *testing.T, firstLine string, says ...string) {
		t.Helper()
		ran := filepath.Join(t.TempDir(), "sphinx-build-ran")
		venv := envToolchain(t, firstLine, pinsSite(t), ran)
		docs := scratchDocsTree(t)
		before := treeOf(t, docs)
		b, err := buildDocsCmd(t, map[string]string{"python3": standInPython(t, pinsSite(t))},
			"AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv).CombinedOutput()
		out := string(b)
		wantRefused(t, out, err, docs, before, append([]string{"its first line: " + firstLine, "AVELOXIS_DOCS_VENV"}, says...)...)
		if _, err := os.Stat(ran); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("sphinx-build ran through the first line before the refusal (%v):\n%s", err, out)
		}
		if strings.Contains(out, "--version failed") {
			t.Errorf("refused by sphinx-build --version, not by the first line:\n%s", out)
		}
	}

	// 0.29.308 (CI runs ubuntu-latest): more than one word after env with
	// no -S first is read one way by macOS (each word an argument) and
	// another by Linux (one argument, "-u PYTHONWARNINGS python3", which
	// GNU env reads as -u with the name " PYTHONWARNINGS python3", or as
	// the name of one program). Such a line is refused on both, saying
	// why and that -S is the portable form.
	t.Run("more than one word after env without -S first", func(t *testing.T) {
		for _, firstLine := range []string{
			"#!/usr/bin/env -u PYTHONWARNINGS python3",
			"#!/usr/bin/env PATH=" + t.TempDir() + " python3",
			"#!/usr/bin/env -i python3",
			"#!/usr/bin/env python3 -s",
			"#!/usr/bin/env -v -- python3",
			"#!/usr/bin/env -C /tmp python3",
		} {
			t.Run(firstLine, func(t *testing.T) {
				refusedFirst(t, firstLine, "not portable", "one argument", "-S")
			})
		}
	})

	// 0.29.308: GNU env has no -P, so a first line that gives env -P runs
	// on macOS only. It is refused wherever env reads it as an option,
	// with or without -S, with its own message.
	t.Run("env's -P", func(t *testing.T) {
		dir := t.TempDir()
		for _, firstLine := range []string{
			"#!/usr/bin/env -P " + dir + " python3",
			"#!/usr/bin/env -S -P " + dir + " python3",
			"#!/usr/bin/env -S -u PYTHONWARNINGS -P " + dir + " python3",
			"#!/usr/bin/env -S -P/usr/bin python3",
			"#!/usr/bin/env -P/usr/bin python3",
			"#!/usr/bin/env -P",
		} {
			t.Run(firstLine, func(t *testing.T) {
				refusedFirst(t, firstLine, "-P", "GNU env")
			})
		}
	})

	// N2 (review of 0.29.307): an option or form of env the script does not
	// model could have the check run in another Python than the build (-C
	// changes the directory the build runs in; -i, - and -u PATH leave env
	// searching a default path; a quoted or $ -S string is split by rules of
	// env's own; GNU's long options and -a). Such a first line is refused,
	// naming it and AVELOXIS_DOCS_VENV, before anything is run through it.
	// In the -S form (0.29.308), so that it is this refusal that is made;
	// a control character in a word is one too (GNU's -S also splits at a
	// carriage return, vertical tab or form feed, which BSD's does not: a
	// first line saved with CRLF), as is a second -S.
	t.Run("a first line env reads in a way the script does not model", func(t *testing.T) {
		for _, firstLine := range []string{
			"#!/usr/bin/env -S -C /tmp python3",
			"#!/usr/bin/env -S -i python3",
			"#!/usr/bin/env -S - python3",
			"#!/usr/bin/env -S -u PATH python3",
			"#!/usr/bin/env -S -i -u PATH python3",
			`#!/usr/bin/env -S "python3"`,
			"#!/usr/bin/env -S 'python3' -s",
			"#!/usr/bin/env -S python3 ${PYFLAGS}",
			`#!/usr/bin/env -S python3 \_-s`,
			"#!/usr/bin/env -S python3 #-s",
			"#!/usr/bin/env -S python3 -s\r",
			"#!/usr/bin/env -S -S python3",
			"#!/usr/bin/env -S -uPYTHONWARNINGS python3",
			"#!/usr/bin/env -S -iS python3",
			"#!/usr/bin/env -S -0 python3",
			"#!/usr/bin/env -S -a sphinx python3",
			"#!/usr/bin/env -S --chdir=/tmp python3",
			"#!/usr/bin/env -S --ignore-environment python3",
			"#!/usr/bin/env -S -u",
			"#!/usr/bin/env -u",
		} {
			t.Run(firstLine, func(t *testing.T) {
				refusedFirst(t, firstLine)
			})
		}
	})

	t.Run("a wrapper run by env, with no Python beside it", func(t *testing.T) {
		bash, err := exec.LookPath("bash")
		if err != nil {
			t.Skip("bash not installed")
		}
		venv := t.TempDir()
		writeExecutable(t, filepath.Join(venv, "bin", "sphinx-build"), "#!/usr/bin/env bash\nif [ \"$1\" = --version ]; then echo 'sphinx-build "+pins["sphinx"]+"'; exit 0; fi\nexit 1\n")
		marks := t.TempDir()
		ran := filepath.Join(marks, "bash-ran")
		docs := scratchDocsTree(t)
		before := treeOf(t, docs)
		// A bash on PATH, as env finds it (for sphinx-build --version too),
		// that says when it is run with the check's -P.
		out, err := buildDocsCmd(t, map[string]string{"bash": "#!/bin/sh\nfor a; do [ \"$a\" = -P ] && : >'" + ran + "'; done\nexec '" + bash + "' \"$@\"\n"},
			"AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv).CombinedOutput()
		wantRefused(t, string(out), err, docs, before, "names no Python", "AVELOXIS_DOCS_VENV")
		if _, err := os.Stat(ran); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the pin check was run under bash (%v):\n%s", err, out)
		}
	})
}

// B5 (review of 0.29.306): the check runs with the first line's own
// interpreter flags, then -P -B. A first line with -E makes the build's
// Python ignore PYTHONNOUSERSITE, so the user site is on its path; the
// check, run without -E, did not see it. The Python is a virtualenv with the
// system site (one without it has no user site at all), which puts the user
// site after its own site-packages: a pin missing from the virtualenv and
// present in the user site is what the build runs with, so the check must
// see it there, at the pinned version (the build goes ahead, where it was
// refused as not installed) or at another (refused, naming that version).
func TestBuildDocsChecksWithTheFirstLinesFlags(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}
	pins, _ := docsPins(srctest.Read(t, "docs/requirements.txt"))
	const userOnly = "sphinx-rtd-theme"
	if pins[userOnly] == "" || pins[userOnly] == "9.9.9" {
		t.Fatalf("the user site's other version must differ from the %s pin %q", userOnly, pins[userOnly])
	}
	pyEnv := func(home string) []string {
		env := []string{"HOME=" + home, "PYTHONDONTWRITEBYTECODE=1"}
		for _, kv := range os.Environ() {
			if k, _, _ := strings.Cut(kv, "="); k != "HOME" && !strings.HasPrefix(k, "PYTHON") {
				env = append(env, kv)
			}
		}
		return env
	}
	for _, c := range []struct {
		name, version string
		refused       bool
	}{
		{"at the pinned version", pins[userOnly], false},
		{"at another version", "9.9.9", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			venv := t.TempDir()
			mk := exec.Command(python, "-m", "venv", "--without-pip", "--system-site-packages", venv)
			mk.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1")
			if out, err := mk.CombinedOutput(); err != nil {
				t.Skipf("python3's venv module is not installed: %v\n%s", err, out)
			}
			vpy := filepath.Join(venv, "bin", "python3")
			q := exec.Command(vpy, "-c", "import sysconfig; print(sysconfig.get_path('purelib'))")
			q.Env = pyEnv(t.TempDir())
			purelib, err := q.Output()
			if err != nil {
				t.Fatalf("the virtualenv's site-packages: %v", err)
			}
			inVenv := maps.Clone(pins)
			delete(inVenv, userOnly)
			writeDistInfos(t, strings.TrimSpace(string(purelib)), inVenv)
			home := t.TempDir()
			q = exec.Command(vpy, "-E", "-c", "import site; print(site.ENABLE_USER_SITE, site.getusersitepackages())")
			q.Env = pyEnv(home)
			got, err := q.Output()
			enabled, user, _ := strings.Cut(strings.TrimSpace(string(got)), " ")
			// A premise of the test, not a property it may skip for: a
			// CPython run by its own user has a user site.
			if err != nil || enabled != "True" {
				t.Fatalf("the premise: the virtualenv's Python has a user site under -E (%q, %v)", got, err)
			}
			writeDistInfos(t, user, map[string]string{userOnly: c.version})
			// The premise: under -E the build's Python sees the user site's
			// copy, PYTHONNOUSERSITE or not; without -E, it sees none.
			see := func(flags ...string) string {
				q := exec.Command(vpy, append(flags, "-c", "import importlib.metadata as md\ntry: print(md.version('"+userOnly+"'))\nexcept md.PackageNotFoundError: print('none')")...)
				q.Env = append(pyEnv(home), "PYTHONNOUSERSITE=1")
				got, err := q.Output()
				if err != nil {
					t.Fatalf("%v: %v", flags, err)
				}
				return strings.TrimSpace(string(got))
			}
			if with, without := see("-E"), see(); with != c.version || without != "none" {
				t.Fatalf("the premise: with -E the Python sees %s %q, want %q; without, %q, want none", userOnly, with, c.version, without)
			}
			writeExecutable(t, filepath.Join(venv, "bin", "sphinx-build"), "#!"+vpy+` -E
import importlib.metadata as md, os, sys
if sys.argv[1:] == ["--version"]:
    print("sphinx-build `+pins["sphinx"]+`")
    sys.exit(0)
out = sys.argv[-1]
os.makedirs(out)
with open(os.path.join(out, "index.html"), "w") as f:
    f.write("built; sphinx-rtd-theme %s\n" % md.version("sphinx-rtd-theme"))
`)
			docs := scratchDocsTree(t)
			before := treeOf(t, docs)
			out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv, "HOME="+home)
			if c.refused {
				wantRefused(t, out, err, docs, before, userOnly+"=="+pins[userOnly]+" is pinned, "+c.version+" is installed")
				return
			}
			if err != nil {
				t.Fatalf("a toolchain whose -E Python sees every pin was refused: %v\n%s", err, out)
			}
			if got, want := treeOf(t, docs)["_build/html/index.html"], "built; sphinx-rtd-theme "+c.version+"\n"; got != want {
				t.Errorf("the site is not the new build's: %q, want %q", got, want)
			}
		})
	}
}

// B6 (review of 0.29.306): the check needs python -P, which Python 3.11
// added. An older Python is refused up front, by its version, not with
// "Unknown option: -P"; a Python whose version cannot be read is refused
// too. The stand-ins answer as such a Python would (the version line the
// probe prints, 0.29.308).
func TestBuildDocsRefusesAPythonOlderThanTheCheckNeeds(t *testing.T) {
	for _, c := range []struct {
		name, python string
		says         []string
	}{
		{"Python 3.10", "#!/bin/sh\nfor a; do [ \"$a\" = -P ] && { echo 'Unknown option: -P' >&2; exit 2; }; done\necho pyversion=3.10\n",
			[]string{"Python 3.10 (", ") is older than 3.11, which the pin check needs"}},
		{"a version that cannot be read", "#!/bin/sh\necho 'not a version'\n",
			[]string{"could not tell which Python", "not a version"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			venv := launcherToolchain(t, c.python, "exit 1")
			docs := scratchDocsTree(t)
			before := treeOf(t, docs)
			out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
			wantRefused(t, out, err, docs, before, c.says...)
			if strings.Contains(out, "Unknown option") {
				t.Errorf("the refusal is Python's own error:\n%s", out)
			}
		})
	}
}

// B4 (review of 0.29.306): a lock no run holds (a run killed with SIGKILL,
// or on a host that crashed) is told apart from a live one by the owner it
// records, and the refusal says how, and how to remove it. A site such a run
// left aside is named, since the tracked site may not be as it was.
func TestBuildDocsSaysWhoHoldsTheLockAndWhatAStoppedRunLeft(t *testing.T) {
	venv := launcherToolchain(t, standInPython(t, pinsSite(t)), "mkdir -p \"$out\" && echo built >\"$out/index.html\"")

	t.Run("a lock with no owner, and a site left aside", func(t *testing.T) {
		docs := scratchDocsTree(t)
		lock := filepath.Join(docs, "_build", ".build-docs.lock")
		if err := os.Mkdir(lock, 0o755); err != nil {
			t.Fatal(err)
		}
		aside := filepath.Join(docs, "_build", ".html-build.Ab12Cd", "previous")
		if err := os.Mkdir(filepath.Dir(aside), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(docs, "_build", "html"), aside); err != nil {
			t.Fatal(err)
		}
		before := treeOf(t, docs)
		out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
		// The ps hint's grep does not find itself (N5, review of 0.29.307).
		wantRefused(t, out, err, docs, before, "it records no owner", "rm -rf \""+lock+"\"", "SIGKILL", aside, "grep '[b]uild-docs'")
		if strings.Contains(out, "is as it was") {
			t.Errorf("the refusal says the site is as it was, with a site left aside:\n%s", out)
		}
	})

	t.Run("a live run's lock", func(t *testing.T) {
		docs := scratchDocsTree(t)
		first := startPausedBuild(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
		before := treeOf(t, docs)
		out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
		pid := strconv.Itoa(first.cmd.Process.Pid)
		lock := filepath.Join(docs, "_build", ".build-docs.lock")
		// kill -0 fails for another user's live process too (N6, review of
		// 0.29.307), so its failure alone does not make the lock stale.
		wantRefused(t, out, err, docs, before, "another build-docs run is going", "pid "+pid, "kill -0 "+pid, "or it belongs to another user", "rm -rf \""+lock+"\"")
	})

	// N5 (review of 0.29.307): an owner file that is there but cannot be
	// read is said to be so, not taken for a lock that records no owner.
	t.Run("an owner file that cannot be read", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root: a file of mode 000 can be read")
		}
		docs := scratchDocsTree(t)
		lock := filepath.Join(docs, "_build", ".build-docs.lock")
		owner := filepath.Join(lock, "owner")
		writeExecutable(t, owner, "pid 1\nstarted 2026-12-03T00:00:00Z\n")
		if err := os.Chmod(owner, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(owner, 0o644) })
		site := treeOf(t, filepath.Join(docs, "_build", "html"))
		out, err := buildDocsRun(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			t.Fatalf("want exit status 1, got %v:\n%s", err, out)
		}
		if !strings.Contains(out, "its owner file cannot be read") || strings.Contains(out, "records no owner") {
			t.Errorf("the refusal does not say the owner file cannot be read:\n%s", out)
		}
		if info, err := os.Lstat(owner); err != nil || info.Mode().Perm() != 0 {
			t.Errorf("the lock's owner file was changed (%v, %v)", info, err)
		}
		if got := treeOf(t, filepath.Join(docs, "_build", "html")); !maps.Equal(got, site) {
			t.Errorf("the site changed: %q", got)
		}
	})
}

// N1 (review of 0.29.307): the version probe read everything the Python
// wrote, standard error included, and wanted the whole of it to be "N.N", so
// a working Python that says something as it starts (a PYTHONWARNINGS it
// cannot parse, -X importtime, -v) was refused as one whose version could
// not be read. Only standard output is read now, and in it the one line that
// says the version.
func TestBuildDocsReadsThePythonsVersionPastWhatItSaysAsItStarts(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}
	// The premise: this Python says something on standard error as it starts
	// with PYTHONWARNINGS=bogus, and runs the program all the same.
	probe := exec.Command(python, "-c", "print('ran')")
	probe.Env = append(os.Environ(), "PYTHONWARNINGS=bogus")
	var stderr bytes.Buffer
	probe.Stderr = &stderr
	if got, err := probe.Output(); err != nil || strings.TrimSpace(string(got)) != "ran" || stderr.Len() == 0 {
		t.Fatalf("the premise: python3 with PYTHONWARNINGS=bogus runs and writes to standard error (stdout %q, stderr %q, %v)", got, stderr.String(), err)
	}
	for _, c := range []struct {
		name, python string
		env          []string
	}{
		{"PYTHONWARNINGS it cannot parse", standInPython(t, pinsSite(t)), []string{"PYTHONWARNINGS=bogus"}},
		{"a line on standard error before anything else", "#!/bin/sh\necho 'something said as it starts' >&2\n" + strings.TrimPrefix(standInPython(t, pinsSite(t)), "#!/bin/sh\n"), nil},
		// Read with standard output, standard error not ended by a newline
		// would run into the version line.
		{"standard error with no newline", "#!/bin/sh\nprintf 'said with no newline' >&2\n" + strings.TrimPrefix(standInPython(t, pinsSite(t)), "#!/bin/sh\n"), nil},
		// A startup hook (a sitecustomize) that prints: the version is the
		// one line that says it, not the whole of standard output.
		{"a line on standard output before the version", "#!/bin/sh\necho 'a startup hook says hello'\n" + strings.TrimPrefix(standInPython(t, pinsSite(t)), "#!/bin/sh\n"), nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			venv := launcherToolchain(t, c.python, "mkdir -p \"$out\" && echo built >\"$out/index.html\"")
			docs := scratchDocsTree(t)
			out, err := buildDocsRun(t, append([]string{"AVELOXIS_DOCS_DIR=" + docs, "AVELOXIS_DOCS_VENV=" + venv}, c.env...)...)
			if err != nil {
				t.Fatalf("a Python that says something as it starts was refused: %v\n%s", err, out)
			}
			if got := treeOf(t, docs)["_build/html/index.html"]; got != "built\n" {
				t.Errorf("the site is not the new build's: %q", got)
			}
		})
	}
}

// N4 (review of 0.29.307): the cleanup ignored INT, TERM and HUP, and the
// programs it ran inherited that, so a Ctrl-C could not stop an rm that
// hung. The cleanup's trap does nothing now, and its programs keep the
// default: here the build fails, the cleanup's rm of the build directory
// waits, and the whole process group gets SIGINT, as a terminal sends it.
// The rm is stopped, the run says it could not remove the directory,
// removes its lock, and ends at once.
func TestBuildDocsCtrlCStopsAHungRemovalInItsCleanup(t *testing.T) {
	docs := scratchDocsTree(t)
	venv := launcherToolchain(t, standInPython(t, pinsSite(t)), "mkdir -p \"$out\"\nexit 1")
	marks := t.TempDir()
	mark, goOn := filepath.Join(marks, "cleaning"), filepath.Join(marks, "go-on")
	cmd := buildDocsCmd(t, map[string]string{"rm": rmShim(t)},
		"AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv, "RM_MARK="+mark, "RM_GO="+goOn)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = os.WriteFile(goOn, nil, 0o644)
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
	})
	for deadline := time.Now().Add(30 * time.Second); ; {
		if _, err := os.Stat(mark); err == nil {
			break
		}
		select {
		case err := <-done:
			done <- err
			t.Fatalf("the run ended before its cleanup removed the build directory: %v\n%s", err, &buf)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run did not reach its cleanup in 30 s:\n%s", &buf)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	// The rm shim waits up to 30 s for go-on, which is not given: a run that
	// cannot stop it ends only then.
	var err error
	select {
	case err = <-done:
		done <- err
	case <-time.After(10 * time.Second):
		_ = os.WriteFile(goOn, nil, 0o644)
		err = <-done
		done <- err
		t.Fatalf("the run did not end within 10 s of a Ctrl-C during its cleanup's rm (it ended once the rm was let go: %v):\n%s", err, &buf)
	}
	out := buf.String()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Errorf("want exit status 1 (the refusal it was), got %v:\n%s", err, out)
	}
	if !strings.Contains(out, "could not remove this run's build directory") {
		t.Errorf("the run does not say the stopped rm left its build directory:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(docs, "_build", ".build-docs.lock")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the run's lock was left behind (%v):\n%s", err, out)
	}
}

// N6 (review of 0.29.307): the cleanup removed the lock without looking
// whose it was. It removes it only when the owner file names this run, or
// when there is no owner file (a run stopped before it wrote one; here, one
// removed by hand); a lock someone replaced by hand is left, and said so.
func TestBuildDocsRemovesOnlyItsOwnLock(t *testing.T) {
	venv := launcherToolchain(t, standInPython(t, pinsSite(t)), "mkdir -p \"$out\" && echo built >\"$out/index.html\"")

	t.Run("a lock replaced by hand", func(t *testing.T) {
		docs := scratchDocsTree(t)
		lock := filepath.Join(docs, "_build", ".build-docs.lock")
		run := startPausedBuild(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
		if err := os.RemoveAll(lock); err != nil {
			t.Fatal(err)
		}
		const theirs = "pid 999999999\nstarted 2026-12-03T00:00:00Z\n"
		writeExecutable(t, filepath.Join(lock, "owner"), theirs)
		out, err := run.resume(t)
		if err != nil {
			t.Fatalf("the run: %v\n%s", err, out)
		}
		if got, err := os.ReadFile(filepath.Join(lock, "owner")); err != nil || string(got) != theirs {
			t.Errorf("the lock someone put in place was removed or changed (%q, %v):\n%s", got, err, out)
		}
		if !strings.Contains(out, "replaced by hand") || !strings.Contains(out, lock) {
			t.Errorf("the run does not say the lock was replaced by hand and left:\n%s", out)
		}
	})

	t.Run("its lock, with the owner file removed", func(t *testing.T) {
		docs := scratchDocsTree(t)
		lock := filepath.Join(docs, "_build", ".build-docs.lock")
		run := startPausedBuild(t, "AVELOXIS_DOCS_DIR="+docs, "AVELOXIS_DOCS_VENV="+venv)
		if err := os.Remove(filepath.Join(lock, "owner")); err != nil {
			t.Fatal(err)
		}
		out, err := run.resume(t)
		if err != nil {
			t.Fatalf("the run: %v\n%s", err, out)
		}
		if _, err := os.Stat(lock); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the run's lock, with no owner file, was left behind (%v):\n%s", err, out)
		}
		if strings.Contains(out, "replaced by hand") {
			t.Errorf("the run's own lock was taken for one replaced by hand:\n%s", out)
		}
	})
}

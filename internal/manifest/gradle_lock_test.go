// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The format as LockFileReaderWriter reads it: lines not trimmed, comments
// and blank lines dropped, empty= listing configurations with no module,
// String.split dropping trailing empty parts, a line of other than two parts
// by '=' or a module of other than three by ':' refused.
func TestTheGradleLockfileIsReadAsGradleReadsIt(t *testing.T) {
	st := ParseGradleLockfile([]byte("# comment\r\ng:a:1.0=compileClasspath,runtimeClasspath\n\ng:b:2.0=testCompileClasspath,\nempty=annotationProcessor,x\n"))
	if st.Malformed {
		t.Fatal("a well-formed file read as malformed")
	}
	want := map[string]map[string]string{
		"compileClasspath": {"g:a": "1.0"}, "runtimeClasspath": {"g:a": "1.0"}, "testCompileClasspath": {"g:b": "2.0"},
		"annotationProcessor": {}, "x": {},
	}
	if !reflect.DeepEqual(st.ByID, want) {
		t.Errorf("lock ids %v, want %v", st.ByID, want)
	}
	// A line not of two parts by '=' refuses the whole file as it is read
	// (LockFileReaderWriter.parseLine); so does a byte-order mark before a
	// comment (it is part of the first line).
	for _, bad := range []string{"g:a:1.0", "g:a:1.0=a=b", "\xef\xbb\xbf# comment"} {
		if !ParseGradleLockfile([]byte(bad + "\n")).Malformed {
			t.Errorf("%q: Gradle refuses the file; read as well-formed", bad)
		}
	}
	// A module that is not group:name:version fails only the lock ids it is
	// listed for, when their state is loaded (DefaultDependencyLockingProvider
	// .loadLockState 123-126; review 47, M-1).
	for _, bad := range []string{"g:a=compileClasspath", "g:a:1.0:x=compileClasspath", "g:a:=compileClasspath"} {
		st := ParseGradleLockfile([]byte(bad + "\ng:b:2.0=runtimeClasspath\n"))
		if st.Malformed || !st.BadIDs["compileClasspath"] || st.BadIDs["runtimeClasspath"] || st.ByID["runtimeClasspath"]["g:b"] != "2.0" {
			t.Errorf("%q: %+v; want compileClasspath's state refused and runtimeClasspath's read", bad, st)
		}
	}
	if got := javaSplit("a,b,,", ','); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Errorf("trailing empty parts: %q", got)
	}
	if got := javaSplit(",a", ','); !reflect.DeepEqual(got, []string{"", "a"}) {
		t.Errorf("a leading empty part is kept: %q", got)
	}
}

func lockTree(t *testing.T, files map[string]string) map[string]model.LibyearDep {
	t.Helper()
	root := t.TempDir()
	for rel, body := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	d := NewWalk(root, nil).Read(filepath.Join(root, "app", "build.gradle"), Options{})
	if d.Failure != nil {
		t.Fatalf("%v", d.Failure)
	}
	out := map[string]model.LibyearDep{}
	for _, dep := range d.Deps {
		out[dep.Name] = dep
	}
	return out
}

// Lock state decides only where Gradle uses it: the project's own lock
// file, for an activated configuration (DefaultDependencyLockingProvider).
func TestLockStateDecidesWhereGradleUsesIt(t *testing.T) {
	const lock = "g:m:1.0=compileClasspath,runtimeClasspath\nempty=\n"
	settings := "include 'app'\n"
	for name, c := range map[string]struct {
		files                   map[string]string
		version, source, reason string
	}{
		"locking on, the project's own lock file": {map[string]string{"build.gradle": "allprojects { dependencyLocking { lockAllConfigurations() } }\n",
			"app/build.gradle": "dependencies { implementation 'g:m:1.+' }\n", "app/gradle.lockfile": lock}, "1.0", model.VersionSourceLocked, ""},
		"locking off: the lock file is not read": {map[string]string{
			"app/build.gradle": "dependencies { implementation 'g:m:1.2' }\n", "app/gradle.lockfile": lock}, "1.2", "", ""},
		"a lock file of the root does not lock the project": {map[string]string{"build.gradle": "dependencyLocking { lockAllConfigurations() }\n",
			"gradle.lockfile": lock, "app/build.gradle": "dependencies { implementation 'g:m:1.2' }\n"}, "1.2", "", ""},
		"one configuration activated": {map[string]string{"app/build.gradle": "configurations.compileClasspath { resolutionStrategy.activateDependencyLocking() }\ndependencies { implementation 'g:m:1.+' }\n",
			"app/gradle.lockfile": lock}, "1.0", model.VersionSourceLocked, ""},
		"another configuration activated": {map[string]string{"app/build.gradle": "configurations.testCompileClasspath { resolutionStrategy.activateDependencyLocking() }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "1.2", "", ""},
		"the lock file moved": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockFile = file(\"$rootDir/locks/app.lockfile\")\n}\ndependencies { implementation 'g:m:1.+' }\n",
			"locks/app.lockfile": lock}, "1.0", model.VersionSourceLocked, ""},
		"legacy per-configuration lock files": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\ndependencies { implementation 'g:m:1.+' }\n",
			"app/gradle/dependency-locks/compileClasspath.lockfile": "g:m:1.0\n"}, "1.0", model.VersionSourceLocked, ""},
		"locked, the name not in the state: the build fails": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": "g:other:1.0=compileClasspath\n"}, "", "", model.VersionReasonValueNotRead},
		"STRICT with no state for the configuration": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockMode = LockMode.STRICT\n}\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": "empty=runtimeClasspath\n"}, "", "", model.VersionReasonValueNotRead},
		"LENIENT, the declaration above the lock": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockMode = LockMode.LENIENT\n}\ndependencies { implementation 'g:m:2.0' }\n",
			"app/gradle.lockfile": lock}, "2.0", "", ""},
		"a malformed lock file, locking on": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": "g:m:1.0\n"}, "", "", model.VersionReasonValueNotRead},
		// D6: whether locking is on is not known (a condition the reader
		// cannot decide): the lock decides where it agrees, and nothing
		// is said where it does not.
		"activation not known, the lock agrees": {map[string]string{"app/build.gradle": "if (System.getenv('X')) { dependencyLocking { lockAllConfigurations() } }\ndependencies { implementation 'g:m:1.0' }\n",
			"app/gradle.lockfile": lock}, "1.0", model.VersionSourceLocked, ""},
		"activation not known, the lock differs": {map[string]string{"app/build.gradle": "if (System.getenv('X')) { dependencyLocking { lockAllConfigurations() } }\ndependencies { implementation 'g:m:1.+' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		// Review 47: the order the statements ran in (O5), every spelling
		// of a configuration (I2, M-2), ignoredDependencies, a lock file
		// the reader cannot name, a closure that is not run, lock files
		// Gradle reads per line (M-1) and as bytes (L-1).
		"lockAll, then the classpath deactivated": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\nconfigurations.compileClasspath.resolutionStrategy.deactivateDependencyLocking()\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "1.2", "", ""},
		"lockAll, then configurations.all deactivates": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\nconfigurations.all { resolutionStrategy.deactivateDependencyLocking() }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "1.2", "", ""},
		"activated, then unlockAllConfigurations": {map[string]string{"app/build.gradle": "configurations.compileClasspath.resolutionStrategy.activateDependencyLocking()\ndependencyLocking { unlockAllConfigurations() }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "1.2", "", ""},
		"nested blocks deactivate": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\nconfigurations {\n compileClasspath { resolutionStrategy { deactivateDependencyLocking() } }\n}\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "1.2", "", ""},
		"configurations.named activates": {map[string]string{"app/build.gradle": "configurations.named('compileClasspath') { resolutionStrategy.activateDependencyLocking() }\ndependencies { implementation 'g:m:1.+' }\n",
			"app/gradle.lockfile": lock}, "1.0", model.VersionSourceLocked, ""},
		"configurations.getByName(..).resolutionStrategy": {map[string]string{"app/build.gradle": "configurations.getByName('compileClasspath').resolutionStrategy.activateDependencyLocking()\ndependencies { implementation 'g:m:1.+' }\n",
			"app/gradle.lockfile": lock}, "1.0", model.VersionSourceLocked, ""},
		"the resolutionStrategy block of a configuration": {map[string]string{"app/build.gradle": "configurations.compileClasspath.resolutionStrategy { activateDependencyLocking() }\ndependencies { implementation 'g:m:1.+' }\n",
			"app/gradle.lockfile": lock}, "1.0", model.VersionSourceLocked, ""},
		"ignoredDependencies": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n ignoredDependencies.add('g:*')\n}\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "1.2", "", ""},
		"an ignoredDependencies pattern Gradle refuses": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n ignoredDependencies.add('*:*')\n}\ndependencies { implementation 'g:m:1.0' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"a lock file the reader cannot name: never the default one": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockFile = somewhere()\n}\ndependencies { implementation 'g:m:1.+' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"layout.projectDirectory.file": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockFile = layout.projectDirectory.file('locks/a.lockfile')\n}\ndependencies { implementation 'g:m:1.+' }\n",
			"app/gradle.lockfile": "g:m:1.5=compileClasspath\n", "app/locks/a.lockfile": lock}, "1.0", model.VersionSourceLocked, ""},
		"a closure that is not called": {map[string]string{"app/build.gradle": "def c = { dependencyLocking { lockAllConfigurations() } }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"a shape the reader does not know": {map[string]string{"app/build.gradle": "configurations.matching { it.name == 'compileClasspath' }.configureEach { resolutionStrategy.activateDependencyLocking() }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"a malformed module of another lock id": {map[string]string{"build.gradle": "allprojects { dependencyLocking { lockAllConfigurations() } }\n",
			"app/build.gradle": "dependencies { implementation 'g:m:1.+' }\n", "app/gradle.lockfile": lock + "bad:coords=testCompileClasspath\n"}, "1.0", model.VersionSourceLocked, ""},
		// Review 48, H-L: a statement the reader could not read after an
		// activation leaves the lock state not known (D6): withheld where
		// the lock and the declaration differ (Gradle 9.9.1 answered 1.0 or
		// 3.0 in each).
		"lockAll, then a deactivation under a condition not read": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\nif (System.getProperty('x') == null) {\n configurations.compileClasspath.resolutionStrategy.deactivateDependencyLocking()\n}\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"lockAll, then a deactivation in plugins.withId": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\nplugins.withId('java') {\n configurations.compileClasspath.resolutionStrategy.deactivateDependencyLocking()\n}\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"lockAll, then matching().all deactivates": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\nconfigurations.matching { it.name == 'compileClasspath' }.all { resolutionStrategy.deactivateDependencyLocking() }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"lockAll, then withType().configureEach deactivates": {map[string]string{"app/build.gradle": "dependencyLocking { lockAllConfigurations() }\nconfigurations.withType(Configuration).configureEach { resolutionStrategy.deactivateDependencyLocking() }\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"lockAll, a mode not read": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockMode = LockMode.valueOf('LEN' + 'IENT')\n}\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"lockAll, an ignore list from a variable": {map[string]string{"app/build.gradle": "def ign = 'g:m'\ndependencyLocking {\n lockAllConfigurations()\n ignoredDependencies.add(ign)\n}\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		// String.split drops a trailing empty part (LockEntryFilterFactory 41).
		"an ignore list with a trailing comma": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n ignoredDependencies.add('g:m,')\n}\ndependencies { implementation 'g:m:1.2' }\n",
			"app/gradle.lockfile": lock}, "1.2", "", ""},
		"an ignore pattern with a star inside": {map[string]string{"app/build.gradle": "dependencyLocking {\n lockAllConfigurations()\n ignoredDependencies.add('g*x:m')\n}\ndependencies { implementation 'g:m:1.0' }\n",
			"app/gradle.lockfile": lock}, "", "", model.VersionReasonValueNotRead},
		"a byte that is not UTF-8: Gradle refuses the file": {map[string]string{"build.gradle": "allprojects { dependencyLocking { lockAllConfigurations() } }\n",
			"app/build.gradle": "dependencies { implementation 'g:m:1.0' }\n", "app/gradle.lockfile": lock + "g:x\xff:1=compileClasspath\n"}, "", "", model.VersionReasonValueNotRead},
		"a byte-order mark: Gradle refuses the file": {map[string]string{"build.gradle": "allprojects { dependencyLocking { lockAllConfigurations() } }\n",
			"app/build.gradle": "dependencies { implementation 'g:m:1.0' }\n", "app/gradle.lockfile": "\xef\xbb\xbf# c\n" + lock}, "", "", model.VersionReasonValueNotRead},
	} {
		files := map[string]string{"settings.gradle": settings}
		for k, v := range c.files {
			files[k] = v
		}
		d := lockTree(t, files)["g:m"]
		if d.Version != c.version || d.VersionSource != c.source || d.VersionReason != c.reason {
			t.Errorf("%s: g:m at %q (source %q, reason %q); want %q (%q, %q)", name, d.Version, d.VersionSource, d.VersionReason, c.version, c.source, c.reason)
		}
	}
}

// Review 48, L3: a declaration's projects are bits by Gradle's order;
// projects 64 apart (one word apart) are told apart.
func TestADeclarationsProjectsAreTheirOwnBits(t *testing.T) {
	var bits []uint64
	ps := make([]*gProject, 200)
	for i := range ps {
		ps[i] = &gProject{idx: i}
	}
	for _, i := range []int{0, 63, 129} {
		bits = gradleBitSet(bits, ps[i])
	}
	for i, p := range ps {
		want := i == 0 || i == 63 || i == 129
		if gradleBitHas(bits, p) != want {
			t.Errorf("project %d: %v, want %v", i, !want, want)
		}
	}
}

// Project order compares names as String.compareToIgnoreCase, then
// String.compareTo (GUtil.caseInsensitive), over UTF-16 units.
func TestProjectNamesAreOrderedAsJavaOrdersThem(t *testing.T) {
	for _, c := range []struct {
		a, b string
		sign int
	}{
		{"a", "B", -1}, {"B", "a", 1}, {"A", "a", -1}, {"a", "A", 1}, {"ab", "a", 1},
		{"é", "F", 1}, {"É", "é", -1}, {"straße", "STRASSE", 1}, {"\U0001F600", "z", 1}, {"ǅ", "ǆ", -1},
		// A fold of ASCII letters alone orders these the other way (review
		// 46, M6: that revert went green); signs printed by java C.java.
		{"éa", "Éb", -1}, {"Éb", "éa", 1}, {"σa", "Σb", -1}, {"Ña", "ñb", -1},
	} {
		got := gradleCaseInsensitive(c.a, c.b)
		if (got < 0 && c.sign >= 0) || (got > 0 && c.sign <= 0) || (got == 0 && c.sign != 0) {
			t.Errorf("%q vs %q: %d, want sign %d", c.a, c.b, got, c.sign)
		}
	}
}

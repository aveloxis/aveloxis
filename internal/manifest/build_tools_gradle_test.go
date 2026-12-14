// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The Gradle half of the build-tool harness (build_tools_harness_test.go).
//
// Gradle's answer is what its own evaluation of the build scripts DECLARES:
// an init script prints, for every project once it is evaluated, each
// dependency declared on each configuration with the version the script's
// variables, the properties files and the version catalogue gave it.
// Nothing is resolved, so the run is `--offline` and a generated tree may
// name artifacts that do not exist.
//
// What that cannot answer, and what is therefore NOT compared here: a
// version that only RESOLUTION gives. A platform's or a BOM's recommendation
// and everything Spring's dependency-management plugin does (the Spring Boot
// plugin applied with `apply plugin:`, a property that overrides the BOM's)
// need the plugin and the BOM themselves, which are real artifacts on a
// network repository; this harness fetches none. Those rules stay with the
// reader's own tests until a harness with a prepared repository exists.

// gradleInitScript prints one line per declared dependency. A version
// Gradle has none for prints as the word null.
const gradleInitScript = `allprojects { p ->
    p.afterEvaluate {
        p.configurations.each { c ->
            c.dependencies.each { d ->
                println "` + gradleLinePrefix + `|${p.path}|${c.name}|${d.group}|${d.name}|${d.version}"
            }
        }
    }
}
`

// gradleLinePrefix marks the init script's lines among what Gradle prints.
const gradleLinePrefix = "AVELOXIS-DECLARED"

// gradleLineFields is how many fields one of the init script's lines has:
// the prefix, the project, the configuration, the group, the name, the
// version.
const gradleLineFields = 6

// The pieces a case's builds are written with.

// gSettings is a settings.gradle that includes the named projects.
func gSettings(projects ...string) string {
	s := "rootProject.name = 'harness'\n"
	for _, p := range projects {
		s += "include '" + p + "'\n"
	}
	return s
}

// gJava is a Groovy build file of a project with the java plugin: body
// before the dependencies, then the dependencies' lines.
func gJava(body string, deps ...string) string {
	s := "plugins { id 'java' }\n" + body
	if len(deps) > 0 {
		s += "dependencies {\n"
		for _, d := range deps {
			s += "    " + d + "\n"
		}
		s += "}\n"
	}
	return s
}

var (
	gAppM  = []toolSubject{{manifest: "app/build.gradle", module: ":app", dep: "g:m"}}
	gRootM = toolSubject{manifest: "build.gradle", module: ":", dep: "g:m"}
)

// The subjects of the cases with a project between the root and the one
// that declares: ":libs:core" below ":libs".
var (
	gCoreM = []toolSubject{{manifest: "libs/core/build.gradle", module: ":libs:core", dep: "g:m"}}
	gLibsM = toolSubject{manifest: "libs/build.gradle", module: ":libs", dep: "g:m"}
	// gSharedOfApp is g:shared as the root's build file declares it for the
	// project app, inside a subprojects block: the row is the root file's,
	// and the version the one the subproject has.
	gSharedOfApp = toolSubject{manifest: "build.gradle", module: ":app", dep: "g:shared"}
)

// gSubprojectsAssign is a subprojects block that assigns libVersion.
func gSubprojectsAssign(version string) string {
	return "subprojects {\n    ext.libVersion = '" + version + "'\n}\n"
}

// gUsesLibVersion is a subproject that declares g:m at $libVersion.
var gUsesLibVersion = gJava("", `implementation "g:m:$libVersion"`)

// gradleToolCases are the generated Gradle trees: first the shapes the
// reader claims, then one rule each.
func gradleToolCases() []toolCase {
	return []toolCase{
		// Shapes the reader claims.
		{name: "a version catalogue",
			files: map[string]string{
				"settings.gradle":           gSettings("app"),
				"gradle/libs.versions.toml": "[versions]\nmver = \"3.1\"\n[libraries]\nmlib = { module = \"g:m\", version.ref = \"mver\" }\ninline = \"g:inline:1.5\"\ntable = { group = \"g\", name = \"table\", version = \"1.6\" }\n",
				"app/build.gradle":          gJava("", "implementation libs.mlib", "implementation libs.inline", "implementation libs.table"),
			}, subjects: []toolSubject{gAppM[0],
				{manifest: "app/build.gradle", module: ":app", dep: "g:inline"},
				{manifest: "app/build.gradle", module: ":app", dep: "g:table"}}},
		{name: "a catalogue's version in a string",
			files: map[string]string{
				"settings.gradle":           gSettings("app"),
				"gradle/libs.versions.toml": "[versions]\nmver = \"3.1\"\n",
				"app/build.gradle":          gJava("", `implementation "g:m:${libs.versions.mver.get()}"`),
			}, subjects: gAppM},
		{name: "a catalogue written in the settings file",
			files: map[string]string{
				"settings.gradle":  gSettings("app") + "dependencyResolutionManagement {\n    versionCatalogs {\n        libs {\n            version('mver', '3.1')\n            library('mlib', 'g', 'm').versionRef('mver')\n        }\n    }\n}\n",
				"app/build.gradle": gJava("", "implementation libs.mlib"),
			}, subjects: gAppM},
		{name: "gradle.properties",
			files: map[string]string{
				"settings.gradle":   gSettings("app"),
				"gradle.properties": "libVersion=4.5.6\n",
				"app/build.gradle":  gJava("", `implementation "g:m:$libVersion"`, `implementation "g:braces:${libVersion}"`, `implementation group: 'g', name: 'map', version: libVersion`),
			}, subjects: []toolSubject{gAppM[0],
				{manifest: "app/build.gradle", module: ":app", dep: "g:braces"},
				{manifest: "app/build.gradle", module: ":app", dep: "g:map"}}},
		{name: "ext in the root, used by a subproject",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"build.gradle":     "ext {\n    libVersion = '2.0'\n}\n",
				"app/build.gradle": gUsesLibVersion,
			}, subjects: gAppM},
		{name: "ext in the root, named through rootProject",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"build.gradle":     "ext.libVersion = '2.0'\n",
				"app/build.gradle": gJava("", `implementation "g:m:${rootProject.ext.libVersion}"`),
			}, subjects: gAppM},
		{name: "a map of versions in the root's ext",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"build.gradle":     "ext {\n    versions = [m: '2.0']\n}\n",
				"app/build.gradle": gJava("", `implementation "g:m:${versions.m}"`),
			}, subjects: gAppM},
		{name: "a variable of the same file",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"app/build.gradle": gJava("def libVersion = '2.0'\n", `implementation "g:m:$libVersion"`),
			}, subjects: gAppM},
		{name: "a script applied by the root sets ext",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"build.gradle":     "apply from: 'versions.gradle'\n",
				"versions.gradle":  "ext {\n    libVersion = '2.0'\n}\n",
				"app/build.gradle": gUsesLibVersion,
			}, subjects: gAppM},
		{name: "extra in the root, Kotlin scripts",
			files: map[string]string{
				"settings.gradle.kts":  "rootProject.name = \"harness\"\ninclude(\"app\")\n",
				"build.gradle.kts":     "extra[\"libVersion\"] = \"2.0\"\n",
				"app/build.gradle.kts": "plugins { java }\nval libVersion: String by rootProject.extra\ndependencies {\n    implementation(\"g:m:$libVersion\")\n}\n",
			}, subjects: []toolSubject{{manifest: "app/build.gradle.kts", module: ":app", dep: "g:m"}}},
		{name: "a constant of buildSrc",
			files: map[string]string{
				"settings.gradle":                  gSettings("app"),
				"buildSrc/src/main/java/Vers.java": "public class Vers {\n    public static final String M = \"2.0\";\n}\n",
				"app/build.gradle":                 gJava("", `implementation "g:m:${Vers.M}"`),
			}, subjects: gAppM},

		// Where a value is set, and for which projects.
		{name: "a script assigns inside allprojects",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"build.gradle":     gJava("allprojects {\n    ext.libVersion = '2.0'\n}\n", `implementation "g:m:$libVersion"`),
				"app/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gRootM}},
		{name: "allprojects assigns over gradle.properties",
			files: map[string]string{
				"settings.gradle":   gSettings("app"),
				"gradle.properties": "libVersion=1.0\n",
				"build.gradle":      gJava("allprojects {\n    ext.libVersion = '2.0'\n}\n", `implementation "g:m:$libVersion"`),
				"app/build.gradle":  gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gRootM}},
		{name: "subprojects assigns; the root keeps the value of gradle.properties",
			files: map[string]string{
				"settings.gradle":   gSettings("app"),
				"gradle.properties": "libVersion=1.0\n",
				"build.gradle":      gJava("subprojects {\n    ext.libVersion = '2.0'\n}\n", `implementation "g:m:$libVersion"`),
				"app/build.gradle":  gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gRootM}},
		{name: "ext in the root and gradle.properties set one name",
			files: map[string]string{
				"settings.gradle":   gSettings("app"),
				"gradle.properties": "libVersion=1.0\n",
				"build.gradle":      gJava("ext.libVersion = '2.0'\n", `implementation "g:m:$libVersion"`),
				"app/build.gradle":  gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gRootM}},
		{name: "a subproject's own gradle.properties",
			files: map[string]string{
				"settings.gradle":       gSettings("app"),
				"gradle.properties":     "libVersion=1.0\n",
				"app/gradle.properties": "libVersion=3.0\n",
				"build.gradle":          gJava("", `implementation "g:m:$libVersion"`),
				"app/build.gradle":      gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gRootM}},
		{name: "a subproject's ext over the root's",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"build.gradle":     "ext.libVersion = '2.0'\n",
				"app/build.gradle": gJava("ext.libVersion = '3.0'\n", `implementation "g:m:$libVersion"`),
			}, subjects: gAppM},
		{name: "a value assigned twice before its use",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"app/build.gradle": gJava("ext.libVersion = '1.0'\next.libVersion = '2.0'\n", `implementation "g:m:$libVersion"`),
			}, subjects: gAppM},
		{name: "the root declares a subproject's dependencies with its own ext",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"build.gradle":     "ext.libVersion = '2.0'\nsubprojects {\n    apply plugin: 'java'\n    dependencies {\n        implementation \"g:shared:$libVersion\"\n    }\n}\n",
				"app/build.gradle": gUsesLibVersion,
			}, subjects: gAppM},
		{name: "a subproject's gradle.properties and the root's ext set one name",
			files: map[string]string{
				"settings.gradle":       gSettings("app"),
				"app/gradle.properties": "libVersion=3.0\n",
				"build.gradle":          "ext.libVersion = '2.0'\n",
				"app/build.gradle":      gUsesLibVersion,
			}, subjects: gAppM},
		{name: "subprojects assigns over a subproject's gradle.properties",
			files: map[string]string{
				"settings.gradle":       gSettings("app"),
				"app/gradle.properties": "libVersion=3.0\n",
				"build.gradle":          "subprojects {\n    ext.libVersion = '2.0'\n}\n",
				"app/build.gradle":      gUsesLibVersion,
			}, subjects: gAppM},
		{name: "a project between the root and the subproject sets ext",
			files: map[string]string{
				"settings.gradle":        gSettings("libs:core"),
				"build.gradle":           "ext.libVersion = '2.0'\n",
				"libs/build.gradle":      "ext.libVersion = '2.5'\n",
				"libs/core/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{{manifest: "libs/core/build.gradle", module: ":libs:core", dep: "g:m"}}},
		{name: "ext written in its other spellings",
			files: map[string]string{
				"settings.gradle": gSettings("app"),
				"build.gradle":    "ext.set('setVersion', '2.1')\next['indexVersion'] = '2.2'\nproject.ext.projectVersion = '2.3'\n",
				"app/build.gradle": gJava("", `implementation "g:set:$setVersion"`, `implementation "g:index:$indexVersion"`, `implementation "g:project:$projectVersion"`,
					`implementation 'g:concat:' + projectVersion`),
			}, subjects: []toolSubject{
				{manifest: "app/build.gradle", module: ":app", dep: "g:set"},
				{manifest: "app/build.gradle", module: ":app", dep: "g:index"},
				{manifest: "app/build.gradle", module: ":app", dep: "g:project"},
				{manifest: "app/build.gradle", module: ":app", dep: "g:concat"}}},
		{name: "gradle.properties with spaces about the sign",
			files: map[string]string{
				"settings.gradle":   gSettings("app"),
				"gradle.properties": "# a comment\nlibVersion = 4.5.6\n",
				"app/build.gradle":  gUsesLibVersion,
			}, subjects: gAppM},
		// 0.29.277: whose property a name is. Gradle looks a name up on the
		// project a script runs for, then on the projects above it. The
		// root's gradle.properties are set on EVERY project; an assignment
		// inside allprojects or subprojects is made ON each project it is
		// for; a plain ext is the project's own, and only inherited below.
		{name: "a project between has gradle.properties: the one below inherits it over the root's ext",
			files: map[string]string{
				"settings.gradle": gSettings("libs:core"), "build.gradle": "ext.libVersion = '2.0'\n",
				"libs/gradle.properties": "libVersion=3.0\n", "libs/core/build.gradle": gUsesLibVersion,
			}, subjects: gCoreM},
		{name: "the root's gradle.properties over the ext of a project between",
			files: map[string]string{
				"settings.gradle": gSettings("libs:core"), "gradle.properties": "libVersion=1.0\n",
				"libs/build.gradle": gJava("ext.libVersion = '2.5'\n", `implementation "g:m:$libVersion"`), "libs/core/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gCoreM[0], gLibsM}},
		{name: "the root's gradle.properties over the gradle.properties of a project between",
			files: map[string]string{
				"settings.gradle": gSettings("libs:core"), "gradle.properties": "libVersion=1.0\n",
				"libs/gradle.properties": "libVersion=3.0\n", "libs/build.gradle": gUsesLibVersion, "libs/core/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gCoreM[0], gLibsM}},
		{name: "allprojects assigns over a subproject's gradle.properties",
			files: map[string]string{
				"settings.gradle": gSettings("app"), "app/gradle.properties": "libVersion=3.0\n",
				"build.gradle": "allprojects {\n    ext.libVersion = '2.0'\n}\n", "app/build.gradle": gUsesLibVersion,
			}, subjects: gAppM},
		{name: "subprojects of the root and of a project between: the nearer assigns last",
			files: map[string]string{
				"settings.gradle": gSettings("libs:core"), "build.gradle": gSubprojectsAssign("2.0"),
				"libs/build.gradle": gJava(gSubprojectsAssign("2.5"), `implementation "g:m:$libVersion"`), "libs/core/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gCoreM[0], gLibsM}},
		{name: "subprojects of the root assigns on the one below; the ext of the project between is not its own",
			files: map[string]string{
				"settings.gradle": gSettings("libs:core"), "build.gradle": gSubprojectsAssign("2.0"),
				"libs/build.gradle": gJava("ext.libVersion = '2.5'\n", `implementation "g:m:$libVersion"`), "libs/core/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gCoreM[0], gLibsM}},
		{name: "subprojects assigns; the subproject's own ext is assigned after",
			files: map[string]string{
				"settings.gradle": gSettings("app"), "build.gradle": gSubprojectsAssign("2.0"),
				"app/build.gradle": gJava("ext.libVersion = '3.0'\n", `implementation "g:m:$libVersion"`),
			}, subjects: gAppM},
		{name: "subprojects assigns over the gradle.properties of a project between",
			files: map[string]string{
				"settings.gradle": gSettings("libs:core"), "build.gradle": gSubprojectsAssign("2.0"),
				"libs/gradle.properties": "libVersion=3.0\n", "libs/build.gradle": gUsesLibVersion, "libs/core/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gCoreM[0], gLibsM}},
		{name: "a script the root applies sets ext; gradle.properties sets the name too",
			files: map[string]string{
				"settings.gradle": gSettings("app"), "gradle.properties": "libVersion=1.0\n",
				"build.gradle": gJava("apply from: 'versions.gradle'\n", `implementation "g:m:$libVersion"`), "versions.gradle": "ext {\n    libVersion = '2.0'\n}\n",
				"app/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gRootM}},
		{name: "the root's gradle.properties; the subproject's own ext",
			files: map[string]string{
				"settings.gradle": gSettings("app"), "gradle.properties": "libVersion=1.0\n",
				"app/build.gradle": gJava("ext.libVersion = '3.0'\n", `implementation "g:m:$libVersion"`),
			}, subjects: gAppM},
		{name: "a subprojects block declares with a name the root's ext and gradle.properties both set",
			files: map[string]string{
				"settings.gradle": gSettings("app"), "gradle.properties": "libVersion=1.0\n",
				"build.gradle":     "ext.libVersion = '2.0'\nsubprojects {\n    apply plugin: 'java'\n    dependencies {\n        implementation \"g:shared:$libVersion\"\n    }\n}\n",
				"app/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gSharedOfApp}},
		{name: "a subprojects block assigns and declares",
			files: map[string]string{
				"settings.gradle": gSettings("app"), "gradle.properties": "libVersion=1.0\n",
				"build.gradle": gJava("subprojects {\n    apply plugin: 'java'\n    ext.libVersion = '2.0'\n    dependencies {\n        implementation \"g:shared:$libVersion\"\n    }\n}\n",
					`implementation "g:m:$libVersion"`),
				"app/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gRootM, gSharedOfApp}},
		{name: "rootProject names the root's own property, whatever the subproject has",
			files: map[string]string{
				"settings.gradle": gSettings("app"), "gradle.properties": "libVersion=1.0\n",
				"build.gradle": "ext.libVersion = '2.0'\n",
				"app/build.gradle": gJava("", `implementation "g:m:${rootProject.ext.libVersion}"`, `implementation "g:own:${project.ext.libVersion}"`,
					`implementation "g:short:${rootProject.libVersion}"`),
			}, subjects: []toolSubject{gAppM[0],
				{manifest: "app/build.gradle", module: ":app", dep: "g:own"},
				{manifest: "app/build.gradle", module: ":app", dep: "g:short"}}},
		{name: "rootProject named inside the root's own subprojects block",
			files: map[string]string{
				"settings.gradle": gSettings("app"), "gradle.properties": "libVersion=1.0\n",
				"build.gradle":     "ext.libVersion = '2.0'\nsubprojects {\n    apply plugin: 'java'\n    dependencies {\n        implementation \"g:shared:${rootProject.ext.libVersion}\"\n    }\n}\n",
				"app/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gSharedOfApp}},
		// A name assigned twice: the reader gives no version, and since
		// 0.29.277 says so (the known differences).
		{name: "allprojects assigns, then the root's own ext",
			files: map[string]string{
				"settings.gradle":  gSettings("app"),
				"build.gradle":     gJava("allprojects {\n    ext.libVersion = '2.0'\n}\next.libVersion = '4.0'\n", `implementation "g:m:$libVersion"`),
				"app/build.gradle": gUsesLibVersion,
			}, subjects: []toolSubject{gAppM[0], gRootM}},
		{name: "a value assigned twice in the root, read by a subproject",
			files: map[string]string{
				"settings.gradle": gSettings("app"),
				"build.gradle":    "ext.libVersion = '1.0'\next.libVersion = '2.0'\n", "app/build.gradle": gUsesLibVersion,
			}, subjects: gAppM},
		{name: "extra by delegation in the root, Kotlin scripts",
			files: map[string]string{
				"settings.gradle.kts":  "rootProject.name = \"harness\"\ninclude(\"app\")\n",
				"build.gradle.kts":     "val libVersion by extra(\"2.0\")\n",
				"app/build.gradle.kts": "plugins { java }\ndependencies {\n    implementation(\"g:m:${rootProject.extra[\"libVersion\"]}\")\n}\n",
			}, subjects: []toolSubject{{manifest: "app/build.gradle.kts", module: ":app", dep: "g:m"}}},
	}
}

// gradleDeclared is what one run of Gradle said of one tree: per project
// path, every version each dependency ("group:name") is declared at.
type gradleDeclaredModel map[string]map[string][]string

// gradleDeclaredDependencies runs Gradle over the tree at root.
func gradleDeclaredDependencies(t *testing.T, root, userHome string) gradleDeclaredModel {
	t.Helper()
	init := filepath.Join(t.TempDir(), "declared.init.gradle")
	if err := os.WriteFile(init, []byte(gradleInitScript), 0o600); err != nil {
		t.Fatal(err)
	}
	// `help` is a task every build has and that does nothing: the projects
	// are configured, which is all the init script needs.
	out, err := runBuildTool(t, root, []string{"GRADLE_USER_HOME=" + userHome},
		"gradle", "--offline", "--no-daemon", "--quiet", "--init-script", init, "help")
	if err != nil {
		t.Fatalf("gradle failed (%v):\n%s", err, out)
	}
	m := gradleDeclaredModel{}
	projects := 0
	for _, line := range strings.Split(out, "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if f[0] != gradleLinePrefix {
			continue
		}
		if len(f) != gradleLineFields {
			t.Fatalf("a line of the init script does not have its %d fields: %q", gradleLineFields, line)
		}
		path, key, version := f[1], f[3]+":"+f[4], f[5]
		if m[path] == nil {
			m[path] = map[string][]string{}
			projects++
		}
		if version == "null" {
			version = answerNoVersion
		}
		m[path][key] = append(m[path][key], version)
	}
	if projects == 0 {
		t.Fatalf("gradle declared nothing in any project: the init script did not run, or the tree declares nothing:\n%s", out)
	}
	return m
}

func (m gradleDeclaredModel) answer(s toolSubject) string {
	deps, ok := m[s.module]
	if !ok {
		return answerNotInBuild
	}
	versions := append([]string(nil), deps[s.dep]...)
	if len(versions) == 0 {
		return answerNoRow
	}
	sort.Strings(versions)
	return strings.Join(versions, answerRowSeparator)
}

// runGradleCase runs one case and judges each of its subjects.
func runGradleCase(t *testing.T, r differenceReporter, known *knownDifferences, userHome string, c toolCase) {
	t.Helper()
	if len(c.subjects) == 0 {
		t.Fatalf("%s: a case with no subject compares nothing", c.name)
	}
	model := gradleDeclaredDependencies(t, writeToolTree(t, c.files, nil), userHome)
	// The reader has a tree of its own: Gradle leaves .gradle and, for a
	// buildSrc, build directories in the one it ran in.
	readerRoot := writeToolTree(t, c.files, c.readerFiles)
	for _, s := range c.subjects {
		toolSays, readerSays := model.answer(s), readerAnswer(t, readerRoot, s)
		t.Logf("%s %s: gradle %q, reader %q", s.manifest, s.dep, toolSays, readerSays)
		known.compare(r, "gradle", c.name, s, toolSays, readerSays)
	}
}

// TestTheGradleReaderAnswersAsGradleDoes runs Gradle over every generated
// tree and compares, the known differences apart.
func TestTheGradleReaderAnswersAsGradleDoes(t *testing.T) {
	requireBuildTool(t, "gradle")
	userHome := toolDir(t, "AVELOXIS_TEST_GRADLE_HOME")
	logToolVersion(t, []string{"GRADLE_USER_HOME=" + userHome}, "gradle")
	known := newKnownDifferences(knownBuildToolDifferences)
	seen := map[string]bool{}
	for _, c := range gradleToolCases() {
		if seen[c.name] {
			t.Fatalf("two cases are named %q", c.name)
		}
		seen[c.name] = true
		t.Run(c.name, func(t *testing.T) { runGradleCase(t, t, known, userHome, c) })
	}
	known.unmet(t, "gradle")
}

// The control, as for Maven: the reader's tree has another value in
// gradle.properties than the one Gradle ran with.
func TestBuildToolHarnessSeesAPlantedGradleDifference(t *testing.T) {
	requireBuildTool(t, "gradle")
	userHome := toolDir(t, "AVELOXIS_TEST_GRADLE_HOME")

	planted := toolCase{name: "planted", subjects: gAppM, files: map[string]string{
		"settings.gradle":   gSettings("app"),
		"gradle.properties": "libVersion=1.2.3\n",
		"app/build.gradle":  gUsesLibVersion,
	}}
	planted.readerFiles = map[string]string{"gradle.properties": "libVersion=9.9.9\n"}
	var rec recordedReports
	runGradleCase(t, &rec, newKnownDifferences(nil), userHome, planted)
	if len(rec.msgs) != 1 || !strings.Contains(rec.msgs[0], `gradle says "1.2.3", the reader says "9.9.9" (class wrong)`) {
		t.Errorf("a planted wrong version was reported as %q; want one report with Gradle's 1.2.3 and the reader's 9.9.9", rec.msgs)
	}

	planted.readerFiles = nil
	rec = recordedReports{}
	runGradleCase(t, &rec, newKnownDifferences(nil), userHome, planted)
	if len(rec.msgs) != 0 {
		t.Errorf("the tree with nothing planted was reported: %q", rec.msgs)
	}
}

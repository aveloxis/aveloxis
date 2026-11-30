// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

// knownBuildToolDifferences are the places where the reader's answer is not
// the build tool's, as the build-tool harness found them
// (build_tools_harness_test.go) with Maven 3.10.0 and Gradle 9.9.1. Each is
// asserted exactly: both answers, and the class.
//
// To fix one: change the reader, run the harness
// (AVELOXIS_TEST_BUILD_TOOLS=1), and delete the entry the run reports as
// gone. An entry is never edited to follow a reader whose answer moved and
// is still not the tool's without that being a decision.
//
// The classes (classOfDifference): wrong, the reader stores a version the
// tool does not give; withheld, it stores no false version and one row says
// why it has none (version_reason); missing, it stores no false version and
// nothing says one was lost.
var knownBuildToolDifferences = []knownDifference{
	// Maven: a profile whose activation is the building machine's (0.29.277).
	// The reader reads a clone on a server and does not know the machine
	// that builds: what such a profile decides is withheld
	// (profile_not_determined), where Maven, on the machine the harness runs
	// on, has an answer. These are the reader's design, not rules it lacks.
	{tool: "maven", caseName: "a default profile beside a profile the JDK activates", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "1.2.3", readerSays: "withheld:profile_not_determined", class: classWithheld,
		rule: "activeByDefault is off when a sibling profile is active; whether the <jdk> sibling is active is the machine's, so whether the default profile's property stands is not determined"},
	{tool: "maven", caseName: "a profile the JDK activates sets a property", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "9.9.9", readerSays: "withheld:profile_not_determined", class: classWithheld,
		rule: "<jdk>[1.8,)</jdk> is active on every JDK that runs a current Maven; which JDK a build has is the machine's, so the property is not determined"},
	{tool: "maven", caseName: "a property activation: a property the JVM sets", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "9.9.9", readerSays: "withheld:profile_not_determined", class: classWithheld,
		rule: "a <property> activation asks the system properties too; java.version is set by every JVM, and what the machine sets is not determined here"},
	{tool: "maven", caseName: "an os activation that no machine meets", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "1.2.3", readerSays: "withheld:profile_not_determined", class: classWithheld,
		rule: "an <os> activation is the machine's; the reader does not judge even one that no machine meets"},
	{tool: "maven", caseName: "a file activation written with a property nothing sets", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "9.9.9", readerSays: "withheld:profile_not_determined", class: classWithheld,
		rule: "Maven leaves a reference nothing sets as written, and no such file exists; the reader reads only ${basedir} and ${project.basedir} in a <file> path, and any other reference may be the machine's"},
	{tool: "maven", caseName: "a file activation written with a property of the pom", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "9.9.9", readerSays: "withheld:profile_not_determined", class: classWithheld,
		rule: "Maven 3.10 interpolates a <file> path with the pom's own properties; the reader reads only ${basedir} and ${project.basedir} there"},
	{tool: "maven", caseName: "a file activation written with ${pom.basedir}, which Maven does not read", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "1.2.3", readerSays: "withheld:profile_not_determined", class: classWithheld,
		rule: "Maven 3.10 leaves ${pom.basedir} in a <file> path as written, and no such file exists; to the reader it is a reference it does not read"},
	// The same, where the profile also DECLARES the dependency: the pom's
	// own declaration is withheld, and the profile's declaration is a row
	// of its own, as every profile's is whether or not it is active (the
	// inventory is of what the files declare). That row's 2.0 is what makes
	// this one wrong by the harness's rule; it is the same row an inactive
	// profile's declaration has always been.
	{tool: "maven", caseName: "a default profile that is switched off declares the dependency with a version", manifest: "pom.xml", dep: "g:m",
		toolSays: "1.2.3", readerSays: "2.0 + withheld:profile_not_determined", class: classWrong,
		rule: "the <jdk> sibling switches the default profile off on the harness's machine: the pom's declaration takes the managed 1.2.3, and there is no 2.0. " +
			"The reader does not know the machine: the pom's own declaration is withheld, and the profile's declaration stays a row"},

	// Maven: what a default profile holds besides properties and managed
	// entries.
	{tool: "maven", caseName: "a default profile declares a version for a dependency the pom leaves to management", manifest: "pom.xml", dep: "g:m",
		toolSays: "2.0", readerSays: "2.0 + withheld:profile_managed", class: classWithheld,
		rule: "one dependency at the profile's 2.0; the reader stores that row and a second, for the pom's declaration, with no version"},

	// Maven: a pom that is not named pom.xml.
	{tool: "maven", caseName: "a module's pom is not named pom.xml: its own dependencies", manifest: "svc/service-pom.xml", dep: "g:m",
		toolSays: "1.2.3", readerSays: "(not read as a manifest)", class: classMissing,
		rule: "a module's pom of another name is a pom; the roster reads pom.xml only, so its dependencies are not inventoried"},

	// Maven: inheritance and management.
	{tool: "maven", caseName: "a parent found in the build, its relativePath empty", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "(build refused: parent not found)", readerSays: "1.2.3", class: classWrong,
		rule: "Maven 3 does not look in the build for a parent whose <relativePath/> is empty: only in the repositories. " +
			"(Once the parent is installed the answer is the reader's; Maven 4 looks in the build. The reader's choice may be the wanted one.)"},

	// Gradle.
	{tool: "gradle", caseName: "a catalogue written in the settings file", manifest: "app/build.gradle", dep: "g:m",
		toolSays: "3.1", readerSays: "(not declared)", class: classMissing,
		rule: "versionCatalogs { libs { version(...); library(...) } } in the settings file is a catalogue like libs.versions.toml"},
	// Gradle: a name the build assigns twice. Gradle runs the script and the
	// last assignment before the use stands. The reader does not run it: two
	// different values in one file are usually the two branches of a
	// condition, and it gives none. Since 0.29.277 the row says so.
	{tool: "gradle", caseName: "a value assigned twice before its use", manifest: "app/build.gradle", dep: "g:m",
		toolSays: "2.0", readerSays: "withheld:value_not_read", class: classWithheld,
		rule: "the last assignment before the use is the value; the reader gives none for a name assigned twice with different values, and says value_not_read"},
	{tool: "gradle", caseName: "a value assigned twice in the root, read by a subproject", manifest: "app/build.gradle", dep: "g:m",
		toolSays: "2.0", readerSays: "withheld:value_not_read", class: classWithheld,
		rule: "the root's last assignment is what the subproject inherits; the reader hands down no value for a name the file above assigns twice, and says value_not_read"},
	{tool: "gradle", caseName: "allprojects assigns, then the root's own ext", manifest: "build.gradle", dep: "g:m",
		toolSays: "4.0", readerSays: "withheld:value_not_read", class: classWithheld,
		rule: "the root's own later assignment stands for the root (the subproject keeps the block's 2.0, which the reader reads); for the root the reader sees two values and gives none"},
}

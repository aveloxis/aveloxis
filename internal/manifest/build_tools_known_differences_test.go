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
	// The same, where the profile also DECLARES the dependency: the pom's
	// own declaration is withheld, and the profile's declaration is a row
	// of its own, as every profile's is whether or not it is active (the
	// inventory is of what the files declare). That row's 2.0 is what makes
	// this one wrong by the harness's rule; it is the same row an inactive
	// profile's declaration has always been.
	{tool: "maven", caseName: "a default profile that is switched off declares the dependency with a version", manifest: "pom.xml", dep: "g:m",
		toolSays: "1.2.3", readerSays: "1.2.3 + 2.0", class: classWrong,
		rule: "the <jdk>[1.8,) sibling holds on every JDK that runs Maven (decided since review 15a, F8) and switches the default profile off: the pom's declaration takes the managed 1.2.3. " +
			"The declaration of the profile that is off stays a row of its own, valued as if its profile were on (the inventory's rule, Q9)"},

	// Maven: no <os><family> is decided (0.30.4). A family outside Maven's
	// eleven names is matched as a part of the machine's os.name, so it is
	// the building machine's as the eleven are; this case's family is in
	// no system's name, and Maven has the profile off wherever it runs.
	{tool: "maven", caseName: "an os activation that no machine meets", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "1.2.3", readerSays: "withheld:profile_not_determined", class: classWithheld,
		rule: "an <os><family> is the building machine's whatever it names: what its profile would set is withheld"},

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

	// Gradle: none (0.29.294: the reader evaluates in Gradle's order; the
	// remaining differences are the corpus's, gradle_corpus_known.tsv).
}

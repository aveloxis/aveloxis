// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// wb8bbToml is round 8's bb catalogue (WB/r8-B/fx/bb.json): versions
// named kotlin and id, and plugins whose aliases end in kotlin.
const wb8bbToml = "[versions]\nkotlin = \"1.0\"\nid = \"1.0\"\n[plugins]\ncy = { id = \"com.example.y\", version = \"1.0\" }\nkotlin-jvm = { id = \"com.example.y\", version = \"1.0\" }\n"

func wb8bbKts(root string) map[string]string {
	f := wb7zKts(root)
	f["gradle/libs.versions.toml"] = wb8bbToml
	return f
}

// The whole-branch review of 0.29.315 to 0.29.326, round 8, B8-2 (L10 of
// Z-2): pluginLambdaAsks took a property whose last part is a request word
// for a request (libs.versions.kotlin, libs.versions.id, realm-kotlin's
// Versions.kotlin), so the root's entry marked the project and the child's
// versionless x was withheld, where Gradle 9.9.3 declares pluginManagement's
// 2.0 (WB/r8-B/out/oracle-bb.txt b01, b02, b05-b07; six real files hold
// the shape: square/wire's build-support, spotube, realm-kotlin three
// times, compose's test cases). Outside a lambda and a template a word now
// asks only when it is called (id(, kotlin(, alias(, embeddedKotlin(, a
// dotted this.id( too) or is a word id followed by a string (Groovy's
// id 'x'); inside a lambda or a template any request word still asks (Z-2,
// Z-7).
func TestWB8PropertyNamedLikeARequestWordDoesNotMarkTheProject(t *testing.T) {
	x2, y1 := wb4oX+":2.0", wb4oY+":1.0"
	for _, c := range []struct{ name, root string }{
		{"b01", "plugins {\n    id(\"com.example.y\") version libs.versions.kotlin\n}\n"},
		{"b02", "plugins {\n    id(\"com.example.y\").version(libs.versions.kotlin)\n}\n"},
		{"b05", "plugins {\n    id(\"com.example.y\") version libs.versions.id\n}\n"},
		{"b06", "plugins {\n    id(\"com.example.y\") version libs.versions.kotlin apply false\n}\n"},
		{"b07", "plugins {\n    id(\"com.example.y\").version(libs.versions.kotlin).apply(false)\n}\n"},
		// What must still work (oracle-bb.txt b00, b03, b04, b12).
		{"b00", "plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n"},
		{"b03", "plugins {\n    id(\"com.example.y\") version libs.versions.kotlin.get()\n}\n"},
		{"b04", "plugins {\n    id(\"com.example.y\") version \"${libs.versions.kotlin.get()}\"\n}\n"},
		{"b12", "plugins {\n    id(\"com.example.y\") version \"${libs.versions.kotlin.get()}\" apply false\n}\n"},
	} {
		f := wb8bbKts(c.root)
		if got := wb1Markers(t, f, "a/build.gradle.kts"); got != x2 {
			t.Errorf("%s a: %q; want %q (Gradle 9.9.3)", c.name, got, x2)
		}
		if got := wb1Markers(t, f, "build.gradle.kts"); got != y1 && got != wb4oY+"/value_not_read" {
			t.Errorf("%s root: %q; want %q or withheld (Gradle 9.9.3 declares %q)", c.name, got, y1, y1)
		}
	}
}

// pluginLambdaAsks's words outside a lambda and a template: a call or a
// word id with a string asks; a property of that last name does not. In a
// lambda or a template any request word asks, as before (Z-2's l01-l05,
// Z-7's l06 are pinned in TestWB7ZRequestPastTheEntryHeadMarksTheProject).
func TestWB8PluginLambdaAsksCountsOnlyCalledWordsOutsideLambdas(t *testing.T) {
	for _, c := range []struct {
		src  string
		want bool
	}{
		{"id(\"y\") version libs.versions.kotlin", false},
		{"id(\"y\") version Versions.kotlin", false},
		{"id(\"y\") version libs.versions.id", false},
		{"id(\"y\").version(libs.versions.alias)", false},
		{"id(\"y\") version libs.versions.embeddedKotlin apply false", false},
		{"id(\"y\") version kotlin", false},
		{"id(\"y\") version (if (id(\"x\").version(\"1.0\") != null) \"1.0\" else \"2.0\")", true},
		{"id(\"y\").version(this.id(\"x\").version(\"1\").let { \"1.0\" })", true},
		{"id(\"y\") version v apply (kotlin(\"jvm\") == null)", true},
		{"id(\"y\").version(alias(libs.plugins.x).toString())", true},
		{"id(\"y\").version(embeddedKotlin(\"x\").toString())", true},
		{"id 'y' version (id 'x' version '1.0')", true},
		// A line end between the word and its parenthesis (in
		// parentheses Kotlin may read on): asks, an honest hold.
		{"id(\"y\").version(id\n(\"x\"))", true},
		// In a lambda (parenthesised or not) any request word asks.
		{"id(\"y\").version(run { libs.versions.kotlin })", true},
		{"id(\"y\") version \"${libs.versions.kotlin}\"", true},
	} {
		toks := gradleTokens(c.src, gradleGroovy)
		e := &gEval{limit: 1 << 40}
		b := &gradleBuild{ev: &gEvalCtx{e: e}}
		if got := b.pluginLambdaAsks(toks, toks, len(toks)); got != c.want {
			t.Errorf("%q: %v; want %v", c.src, got, c.want)
		}
	}
}

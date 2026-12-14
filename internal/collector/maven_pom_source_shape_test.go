// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/manifest"
)

// storedBeforeTheScope is the extract of body as 0.29.29x to 0.29.309
// stored it: the pom as written (Raw), with no shape and no entry's Scope.
func storedBeforeTheScope(t *testing.T, body string) []byte {
	t.Helper()
	pom, err := manifest.ParseRemotePom(body)
	if err != nil {
		t.Fatal(err)
	}
	pom.Shape = 0
	strip := func(list []manifest.RemoteManaged) {
		for i := range list {
			list[i].Scope = ""
		}
	}
	strip(pom.Managed)
	strip(pom.Raw.Managed)
	for i := range pom.Raw.Profiles {
		strip(pom.Raw.Profiles[i].Managed)
	}
	raw, err := json.Marshal(pom)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"scope"`) || strings.Contains(string(raw), `"shape"`) || !strings.Contains(string(raw), `"raw"`) {
		t.Fatalf("the extract is not of the shape before 0.29.310: %s", raw)
	}
	return raw
}

// bomEntryPom is a parent whose one managed entry imports t:bom:1 with the
// type and scope given, in the pom itself or (inProfile) in a profile.
func bomEntryPom(typ, scope string, inProfile bool) string {
	entry := `<dependencyManagement><dependencies><dependency><groupId>t</groupId><artifactId>bom</artifactId><version>1</version><type>` +
		typ + `</type><scope>` + scope + `</scope></dependency></dependencies></dependencyManagement>`
	body := `<project><groupId>org.remote</groupId><artifactId>parent</artifactId><version>5.0</version><properties><bt>pom</bt><sc>import</sc></properties>`
	if inProfile {
		return body + `<profiles><profile><id>p</id><activation><property><name>p</name></property></activation>` + entry + `</profile></profiles></project>`
	}
	return body + entry + `</project>`
}

// Whole-chunk review 2, M2-4: an extract stored with the pom as written but
// before 0.29.310 has no Scope, so an entry whose type or scope is written
// with a reference reads as an entry, never an import, and a configured
// repository's pom never expires: it kept that answer for good. Such an
// extract is DUE, as one with no Raw is: asked for again, stored in the
// shape of now, and then served from the store. One with no entry that may
// be an import reads as a pom parsed now does, and is not asked for again.
func TestAnExtractThatLostAnImportsScopeIsAskedForAgain(t *testing.T) {
	for _, c := range []struct {
		name, body, scope string
	}{
		{"a type written with a reference", bomEntryPom("${bt}", "import", false), "import"},
		{"a scope written with a reference", bomEntryPom("pom", "${sc}", false), "${sc}"},
		{"both, in a profile", bomEntryPom("${bt}", "${sc}", true), "${sc}"},
	} {
		t.Run(c.name, func(t *testing.T) {
			store, src, _ := earlierFixture(t)
			central := newPomRepo(t, map[string]string{"org.remote:parent:5.0": c.body})
			withMavenRepositories(t, central.srv.URL)
			key := store.key(central.srv.URL, "org.remote", "parent", "5.0")
			store.rows[key] = db.MavenPomResult{Found: true, Extract: storedBeforeTheScope(t, c.body)}

			pom, outcome := src.RemotePom("org.remote", "parent", "5.0", nil)
			if outcome != manifest.RemoteFound || pom == nil || pom.Shape != manifest.RemotePomShape {
				t.Fatalf("answered %+v, outcome %v; want the pom parsed now", pom, outcome)
			}
			if central.asked.Load() != 1 || store.puts != 1 || src.earlierRefetched != 1 {
				t.Errorf("asked %d, stored %d, counted asked again %d; want 1, 1, 1", central.asked.Load(), store.puts, src.earlierRefetched)
			}
			again := decodeStoredPom(store.rows[key].Extract)
			if again == nil || again.Raw == nil || again.Shape != manifest.RemotePomShape || again.EarlierShape() {
				t.Fatalf("stored now: %s; want the shape of now", store.rows[key].Extract)
			}
			if !strings.Contains(string(store.rows[key].Extract), `"scope":"`+c.scope+`"`) {
				t.Errorf("stored now: %s; want the entry's scope %q kept", store.rows[key].Extract, c.scope)
			}
			if _, outcome := src.RemotePom("org.remote", "parent", "5.0", nil); outcome != manifest.RemoteFound || central.asked.Load() != 1 {
				t.Errorf("the second lookup: outcome %v, asked %d times; want the stored pom and no request", outcome, central.asked.Load())
			}
		})
	}
	t.Run("an earlier extract with no entry that may be an import", func(t *testing.T) {
		store, src, _ := earlierFixture(t)
		body := bomEntryPom("pom", "import", false) // a literal import: Import, not Scope, says so
		central := newPomRepo(t, map[string]string{"org.remote:parent:5.0": body})
		withMavenRepositories(t, central.srv.URL)
		store.rows[store.key(central.srv.URL, "org.remote", "parent", "5.0")] = db.MavenPomResult{Found: true, Extract: storedBeforeTheScope(t, body)}
		pom, outcome := src.RemotePom("org.remote", "parent", "5.0", nil)
		if outcome != manifest.RemoteFound || pom == nil || pom.Raw == nil || !pom.Raw.Managed[0].Import {
			t.Fatalf("answered %+v, outcome %v; want the stored extract", pom, outcome)
		}
		if central.asked.Load() != 0 || store.puts != 0 || src.earlierRefetched+src.earlierServedUnfetched+src.earlierServedAfterFailure != 0 {
			t.Errorf("asked %d, stored %d; want an extract that lost nothing served from the store", central.asked.Load(), store.puts)
		}
	})
}

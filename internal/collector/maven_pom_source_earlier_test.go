// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/manifest"
)

// memoryPomStore is the source's storage, in memory.
type memoryPomStore struct {
	rows map[string]db.MavenPomResult
	puts int
}

func (m *memoryPomStore) key(repository, group, artifact, version string) string {
	return repository + "|" + group + ":" + artifact + ":" + version
}

func (m *memoryPomStore) GetMavenPomResult(_ context.Context, repository, group, artifact, version string) (db.MavenPomResult, bool, error) {
	r, ok := m.rows[m.key(repository, group, artifact, version)]
	return r, ok, nil
}

func (m *memoryPomStore) PutMavenPomResult(_ context.Context, repository, group, artifact, version string, found bool, extract []byte, _ time.Duration) error {
	m.puts++
	m.rows[m.key(repository, group, artifact, version)] = db.MavenPomResult{Found: found, Extract: append([]byte(nil), extract...)}
	return nil
}

func (m *memoryPomStore) NotePackageRepositoryHostAnswered(context.Context, string) error { return nil }
func (m *memoryPomStore) GetDistrustedRepositoryHosts(context.Context) ([]string, error) {
	return nil, nil
}

// profiledParentPom has a profile that a property of the command line
// switches on: an extract of the earlier shape has lost it.
const profiledParentPom = `<project><groupId>org.remote</groupId><artifactId>parent</artifactId><version>5.0</version>
<properties><lib.version>7.7.7</lib.version></properties>
<profiles><profile><id>next</id><activation><property><name>next</name></property></activation>
  <properties><lib.version>8.8.8</lib.version></properties></profile></profiles></project>`

// storedBeforeTheStages is the extract of body as it was stored before the pom was
// kept as written.
func storedBeforeTheStages(t *testing.T, body string) []byte {
	t.Helper()
	pom, err := manifest.ParseRemotePom(body)
	if err != nil {
		t.Fatal(err)
	}
	pom.Raw = nil
	raw, err := json.Marshal(pom)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"raw"`) {
		t.Fatalf("the earlier extract holds the pom as written: %s", raw)
	}
	return raw
}

func earlierFixture(t *testing.T) (*memoryPomStore, *mavenPomSource, *bytes.Buffer) {
	t.Helper()
	t.Cleanup(resetRegistryBreakers)
	store := &memoryPomStore{rows: map[string]db.MavenPomResult{}}
	var log bytes.Buffer
	src, err := newMavenPomSource(context.Background(), store, slog.New(slog.NewTextHandler(&log, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return store, src, &log
}

// A stored extract of the earlier shape is asked for again, though a
// configured repository's pom never expires, and is stored as written.
func TestAnExtractOfTheEarlierShapeIsAskedForAgain(t *testing.T) {
	store, src, log := earlierFixture(t)
	central := newPomRepo(t, map[string]string{"org.remote:parent:5.0": profiledParentPom})
	withMavenRepositories(t, central.srv.URL)
	key := store.key(central.srv.URL, "org.remote", "parent", "5.0")
	store.rows[key] = db.MavenPomResult{Found: true, Extract: storedBeforeTheStages(t, profiledParentPom)}

	pom, outcome := src.RemotePom("org.remote", "parent", "5.0", nil)
	if outcome != manifest.RemoteFound || pom == nil || pom.Raw == nil || len(pom.Raw.Profiles) != 1 {
		t.Fatalf("answered %+v, outcome %v; want the pom as written, with its profile", pom, outcome)
	}
	if central.asked.Load() != 1 || store.puts != 1 {
		t.Errorf("the repository was asked %d times and the store written %d times; want once each", central.asked.Load(), store.puts)
	}
	if again := decodeStoredPom(store.rows[key].Extract); again == nil || again.Raw == nil {
		t.Errorf("what is stored now is %s; want the pom as written", store.rows[key].Extract)
	}
	// Stored as written, it is served from the store.
	if _, outcome := src.RemotePom("org.remote", "parent", "5.0", nil); outcome != manifest.RemoteFound || central.asked.Load() != 1 {
		t.Errorf("the second lookup: outcome %v, the repository asked %d times; want the stored pom and no request", outcome, central.asked.Load())
	}
	if src.earlierRefetched != 1 || src.earlierServedAfterFailure != 0 || src.earlierServedUnfetched != 0 {
		t.Errorf("counted asked again %d, served after a failure %d, served unfetched %d; want 1, 0, 0", src.earlierRefetched, src.earlierServedAfterFailure, src.earlierServedUnfetched)
	}
	src.logSummary(7)
	if got := strings.Count(log.String(), "stored parent and BOM poms of the shape before"); got != 1 {
		t.Errorf("the analysis logged %d lines about earlier extracts; want one:\n%s", got, log.String())
	}
}

// When asking again fails, the earlier extract is what is known: it is
// served as it is for that analysis, stays stored, and is asked for again
// at the next.
func TestAnEarlierExtractStandsWhenAskingAgainFails(t *testing.T) {
	store, src, _ := earlierFixture(t)
	central := newPomRepo(t, map[string]string{"org.remote:parent:5.0": profiledParentPom})
	withMavenRepositories(t, central.srv.URL)
	key := store.key(central.srv.URL, "org.remote", "parent", "5.0")
	stored := storedBeforeTheStages(t, profiledParentPom)
	store.rows[key] = db.MavenPomResult{Found: true, Extract: stored}
	central.down.Store(true)

	pom, outcome := src.RemotePom("org.remote", "parent", "5.0", nil)
	if outcome != manifest.RemoteFound || pom == nil || pom.Raw != nil || pom.Properties["lib.version"] != "7.7.7" {
		t.Fatalf("with the repository down: %+v, outcome %v; want the earlier extract, as stored", pom, outcome)
	}
	if !bytes.Equal(store.rows[key].Extract, stored) || store.puts != 0 {
		t.Error("a failed request changed what is stored")
	}
	if src.earlierServedAfterFailure != 1 || src.earlierRefetched != 0 {
		t.Errorf("counted served after a failure %d, asked again %d; want 1, 0", src.earlierServedAfterFailure, src.earlierRefetched)
	}
	// The next analysis asks again.
	resetRegistryBreakers()
	central.down.Store(false)
	_, next, _ := earlierFixtureWith(t, store)
	if pom, outcome := next.RemotePom("org.remote", "parent", "5.0", nil); outcome != manifest.RemoteFound || pom.Raw == nil {
		t.Errorf("the next analysis: %+v, outcome %v; want the pom as written", pom, outcome)
	}
}

func earlierFixtureWith(t *testing.T, store *memoryPomStore) (*memoryPomStore, *mavenPomSource, *bytes.Buffer) {
	t.Helper()
	src, err := newMavenPomSource(context.Background(), store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return store, src, nil
}

// A repository a build declares is not fetched from while
// collection.declared_repository_fetch is off: its earlier extract is served
// as it is, with no request, and counted.
func TestAnEarlierExtractOfARepositoryThatIsNotFetchedFromIsServed(t *testing.T) {
	store, src, _ := earlierFixture(t)
	central := newPomRepo(t, nil)
	declared := newPomRepo(t, map[string]string{"org.remote:parent:5.0": profiledParentPom})
	withMavenRepositories(t, central.srv.URL)
	withDeclaredFetch(t, false)
	store.rows[store.key(declared.srv.URL, "org.remote", "parent", "5.0")] = db.MavenPomResult{Found: true, Extract: storedBeforeTheStages(t, profiledParentPom)}

	pom, outcome := src.RemotePom("org.remote", "parent", "5.0", []string{declared.srv.URL})
	if outcome != manifest.RemoteFound || pom == nil || pom.Raw != nil {
		t.Fatalf("answered %+v, outcome %v; want the earlier extract", pom, outcome)
	}
	if declared.asked.Load() != 0 {
		t.Errorf("a repository that is not fetched from was asked %d times", declared.asked.Load())
	}
	if src.earlierServedUnfetched != 1 {
		t.Errorf("counted %d served unfetched; want 1", src.earlierServedUnfetched)
	}
}

// The stored extract is bounded, and writes a "<" as itself.
func TestTheStoredExtractIsBounded(t *testing.T) {
	pom, err := manifest.ParseRemotePom(`<project><groupId>g</groupId><artifactId>a</artifactId><version>1</version><properties><range>[1,2) &lt; 3 &amp; more</range></properties></project>`)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := encodeStoredPom(pom)
	if err != nil || !strings.Contains(string(raw), `[1,2) < 3 & more`) {
		t.Errorf("encoded %s (%v); want the value written as itself", raw, err)
	}
	if back := decodeStoredPom(raw); back == nil || back.Raw == nil {
		t.Errorf("what was encoded does not decode: %s", raw)
	}
	pom.Raw.Properties = append(pom.Raw.Properties, [2]string{"big", strings.Repeat("x", int(manifestFrameLimit))})
	if _, err := encodeStoredPom(pom); !errors.Is(err, errStoredPomTooLarge) {
		t.Errorf("an extract over the frame: %v; want errStoredPomTooLarge", err)
	}
}

// Review 15b, F3. A pom under the body limit whose extract holds its
// properties twice (as written, and with the default profiles in) fits the
// frame the reader is handed it in, and is stored and used; one whose
// extract does not fit is stored as a definitive "too large" answer and not
// fetched again, and is not known (inherited_lookup_failed in the reader).
func TestAPomUnderTheBodyLimitIsStoredAndOneTooLargeIsAskedForOnce(t *testing.T) {
	var props strings.Builder
	// Seven MiB of properties: under the 8 MiB body limit, and fourteen in
	// the extract, which holds them twice.
	value := strings.Repeat("v", 1<<10)
	for i := 0; props.Len() < 7<<20; i++ {
		fmt.Fprintf(&props, "<p%d>%s</p%d>", i, value, i)
	}
	near := `<project><groupId>org.remote</groupId><artifactId>near</artifactId><version>1</version><properties>` + props.String() + `</properties></project>`
	if int64(len(near)) > mavenPomBodyLimit {
		t.Fatalf("the pom is %d bytes, over the body limit %d: the premise", len(near), mavenPomBodyLimit)
	}
	store, src, log := earlierFixture(t)
	central := newPomRepo(t, map[string]string{"org.remote:near:1": near})
	withMavenRepositories(t, central.srv.URL)
	pom, outcome := src.RemotePom("org.remote", "near", "1", nil)
	if outcome != manifest.RemoteFound || pom == nil || pom.TooLarge {
		t.Fatalf("a pom under the body limit: outcome %v; want it found and used", outcome)
	}
	if got := decodeStoredPom(store.rows[store.key(central.srv.URL, "org.remote", "near", "1")].Extract); got == nil || got.Raw == nil {
		t.Errorf("it was not stored as written")
	}
	// Too large for the frame: the extract of a pom whose one property is
	// as long as the frame (a fake repository, not the body limit).
	store2, src2, log2 := earlierFixture(t)
	big := &manifest.RemotePom{Group: "org.remote", Artifact: "big", Version: "1", Raw: &manifest.RemotePomRaw{Properties: [][2]string{{"p", strings.Repeat("x", int(manifestFrameLimit))}}}}
	if _, err := encodeStoredPom(big); !errors.Is(err, errStoredPomTooLarge) {
		t.Fatalf("the premise: %v", err)
	}
	store2.rows[store2.key(central.srv.URL, "org.remote", "big", "1")] = db.MavenPomResult{Found: true, Extract: tooLargeExtract("org.remote", "big", "1")}
	asked := central.asked.Load()
	for i := 0; i < 2; i++ {
		if pom, outcome := src2.RemotePom("org.remote", "big", "1", nil); outcome != manifest.RemoteFailed || pom != nil {
			t.Errorf("a stored too-large answer: %+v, %v; want not known (RemoteFailed)", pom, outcome)
		}
	}
	if central.asked.Load() != asked {
		t.Errorf("a pom stored as too large was asked for again")
	}
	src2.logSummary(1)
	if !strings.Contains(log2.String(), "too_large_for_the_reader=2") {
		t.Errorf("the analysis line does not count it:\n%s", log2.String())
	}
	_ = log
}

// Review 16, L1: a pom stored as too large is asked for again once the
// expiry it was stored with has passed; a failed request leaves it not
// known, and a pom that now fits is stored and used.
func TestAPomStoredAsTooLargeIsAskedForAgainWhenDue(t *testing.T) {
	small := `<project><groupId>org.remote</groupId><artifactId>big</artifactId><version>1</version><properties><p>v</p></properties></project>`
	central := newPomRepo(t, map[string]string{"org.remote:big:1": small})
	withMavenRepositories(t, central.srv.URL)
	store, src, _ := earlierFixture(t)
	key := store.key(central.srv.URL, "org.remote", "big", "1")
	store.rows[key] = db.MavenPomResult{Found: true, Extract: tooLargeExtract("org.remote", "big", "1"), Expired: true}
	asked := central.asked.Load()
	pom, outcome := src.RemotePom("org.remote", "big", "1", nil)
	if central.asked.Load() == asked {
		t.Fatalf("a due too-large answer was not asked for again")
	}
	if outcome != manifest.RemoteFound || pom == nil || pom.TooLarge {
		t.Errorf("a due too-large answer, now a pom that fits: %+v, %v; want it found", pom, outcome)
	}
	if got := decodeStoredPom(store.rows[key].Extract); got == nil || got.TooLarge {
		t.Errorf("the pom that now fits was not stored in its place")
	}
	// Due, and the repository fails: not known, and nothing else served.
	failing := newPomRepo(t, nil)
	failing.down.Store(true)
	withMavenRepositories(t, failing.srv.URL)
	store2, src2, _ := earlierFixture(t)
	store2.rows[store2.key(failing.srv.URL, "org.remote", "big", "1")] = db.MavenPomResult{Found: true, Extract: tooLargeExtract("org.remote", "big", "1"), Expired: true}
	if pom, outcome := src2.RemotePom("org.remote", "big", "1", nil); pom != nil || outcome != manifest.RemoteFailed {
		t.Errorf("a due too-large answer whose repository fails: %+v, %v; want not known (RemoteFailed)", pom, outcome)
	}
}

// Review 15b, F5: an earlier extract whose repository now answers that it
// has no such pom is replaced by that answer, and is not counted as served.
func TestAnEarlierExtractARepositoryNoLongerHasIsReplacedByTheMiss(t *testing.T) {
	store, src, _ := earlierFixture(t)
	central := newPomRepo(t, nil)
	withMavenRepositories(t, central.srv.URL)
	key := store.key(central.srv.URL, "org.remote", "parent", "5.0")
	store.rows[key] = db.MavenPomResult{Found: true, Extract: storedBeforeTheStages(t, profiledParentPom)}
	if pom, outcome := src.RemotePom("org.remote", "parent", "5.0", nil); outcome != manifest.RemoteNotFound || pom != nil {
		t.Errorf("answered %+v, %v; want not found, as the repository now says", pom, outcome)
	}
	if store.rows[key].Found {
		t.Error("the earlier extract is still stored")
	}
	if src.earlierServedAfterFailure != 0 || src.earlierRefetched != 0 {
		t.Errorf("counted served after a failure %d, asked again %d; want 0 and 0 (nothing was served)", src.earlierServedAfterFailure, src.earlierRefetched)
	}
}

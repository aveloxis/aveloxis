// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// A composer.json may write its repositories as an object keyed by a name
// instead of a list. The object is decoded into a Go map, and the error for
// path repositories that could not be read names the FIRST such file. With
// the map ranged as it came, which file that was differed between two
// readings of one manifest, so the reason stored for the manifest changed
// from one analysis to the next. The entries are taken in key order.
func TestComposerKeyedRepositoriesNameTheSameUnreadFileEveryTime(t *testing.T) {
	const repositories = 12
	files := map[string]string{filepath.Join("app", "composer.json"): "{}"}
	var entries []string
	for i := 0; i < repositories; i++ {
		// 7 is coprime with 12, so every key is written once, in an order
		// that is neither sorted nor reversed. Key r-NN points at the
		// directory pk-(11-NN): the first key is not the first path, so a
		// reader that ordered by path would name another file.
		n := (i*7 + 3) % repositories
		dir := fmt.Sprintf("pk-%02d", repositories-1-n)
		// Over the read bound set below, so the file is refused.
		files[filepath.Join("packages", dir, "composer.json")] = `{"name":"acme/` + dir + `","description":"` + strings.Repeat("x", 2048) + `"}`
		entries = append(entries, fmt.Sprintf(`"r-%02d":{"type":"path","url":"../packages/%s"}`, n, dir))
	}
	root := writeTree(t, files)
	raw := json.RawMessage("{" + strings.Join(entries, ",") + "}")
	restore := SetReadBound(func(string, int64) int64 { return 1024 })
	defer restore()

	const want = "packages/pk-11/composer.json" // the file of the first key, r-00
	named := map[string]int{}
	for i := 0; i < readings; i++ {
		_, err := composerRepositoryPackages(root, filepath.Join(root, "app"), raw)
		if !errors.Is(err, errComposerPartUnread) {
			t.Fatalf("reading %d: %v; want errComposerPartUnread (every path repository's file is over the read bound)", i, err)
		}
		named[err.Error()]++
	}
	if len(named) != 1 {
		t.Errorf("%d readings of one manifest named %d different unread files; want one", readings, len(named))
	}
	for msg := range named {
		if !strings.Contains(msg, want) {
			t.Errorf("the error names %q; want the file of the first repository in key order, %s", msg, want)
		}
	}
}

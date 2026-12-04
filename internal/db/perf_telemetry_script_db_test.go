// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// enable_perf_telemetry.sql refuses BEFORE it changes anything, and a
// refusal is a failing exit status (0.29.261; summary/70, 5.11). Three
// refusals: no name given, an empty name, and a name no database has (a
// misspelt one used to pass the check, change three system settings and
// reload them, and fail only at its \connect).
//
// The success path is not run: it changes server settings.
func TestPerfTelemetryScriptRefusesBeforeItChangesAnything(t *testing.T) {
	const script = "scripts/enable_perf_telemetry.sql"
	sql := srctest.StripSQLComments(srctest.Read(t, script))
	first := strings.Index(sql, "ALTER SYSTEM")
	if first < 0 {
		t.Fatal("the script changes no system setting any more: this test is about the order of its checks; review it")
	}
	for _, check := range []string{":dbname_is_empty", "FROM pg_database WHERE datname = :'dbname' AND datallowconn", ":dbname_missing"} {
		at := strings.Index(sql, check)
		if at < 0 || at > first {
			t.Errorf("%q is at %d and the first ALTER SYSTEM at %d: every check comes before the first change", check, at, first)
		}
	}
	if n := strings.Count(sql[:first], "RAISE EXCEPTION"); n != 2 {
		t.Errorf("%d refusals raise before the first change, want 2 (\\quit exits 0, so a refusal must raise)", n)
	}
	if strings.Contains(sql[:first], `\quit`) {
		t.Error(`a refusal uses \quit, which exits 0`)
	}

	dsn := os.Getenv("AVELOXIS_TEST_DB")
	psql, err := exec.LookPath("psql")
	if dsn == "" || err != nil {
		t.Skip("needs AVELOXIS_TEST_DB and psql to run the refusals")
	}
	file := filepath.Join(srctest.Root(t), script)
	settings := func() string {
		out, err := exec.Command(psql, dsn, "-X", "-Atc",
			`SELECT string_agg(name || '=' || setting, ',' ORDER BY name) FROM pg_settings
			 WHERE name IN ('track_io_timing', 'log_min_duration_statement', 'log_autovacuum_min_duration')`).Output()
		if err != nil {
			t.Fatalf("reading the settings: %v", err)
		}
		return strings.TrimSpace(string(out))
	}
	before := settings()
	for name, c := range map[string]struct {
		args []string
		says string
	}{
		"no name":         {nil, "no database name was given"},
		"an empty name":   {[]string{"-v", "dbname="}, "no database name was given"},
		"a misspelt name": {[]string{"-v", "dbname=no_such_database_avx_zz"}, "no database of that name"},
		// It exists and refuses connections: the name alone would pass.
		"a database that refuses connections": {[]string{"-v", "dbname=template0"}, "no database of that name"},
		"a name with a quote":                 {[]string{"-v", `dbname=no'such"db`}, "no database of that name"},
	} {
		out, err := exec.Command(psql, append([]string{dsn, "-X", "-q"}, append(c.args, "-f", file)...)...).CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 3 {
			t.Errorf("%s: psql ended %v, want exit status 3 (a script stopped on an error)\n%s", name, err, out)
		}
		if !strings.Contains(string(out), c.says) || !strings.Contains(string(out), "Nothing was changed") {
			t.Errorf("%s: the refusal does not say why, or that nothing was changed:\n%s", name, out)
		}
		if strings.Contains(string(out), "ALTER SYSTEM") {
			t.Errorf("%s: a setting was changed:\n%s", name, out)
		}
	}
	if after := settings(); after != before {
		t.Errorf("the settings changed: %s, were %s", after, before)
	}
}

// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package collector — tools.go defines all external tools that Aveloxis
// can optionally use during collection. These tools are installed via
// `aveloxis install-tools` and checked at runtime — if a tool is missing,
// the corresponding analysis phase is silently skipped.
package collector

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// ToolUpdateInterval is how often we check for updated tool versions.
// Default: 30 days. On startup, if the last check was longer ago than this,
// we re-run each installed tool's install: scc's pinned `go install`
// (SCCInstallCmd), the latest release for the others.
const ToolUpdateInterval = 30 * 24 * time.Hour

// ExternalTool describes an optional third-party tool used by Aveloxis.
type ExternalTool struct {
	Name        string                                    // display name
	CheckBinary string                                    // binary name to look up on PATH (exec.LookPath)
	InstallCmd  string                                    // go install or other install command (also used for manual install display)
	InstallFunc func(ctx context.Context) error           // custom install function; takes priority over InstallCmd when set; every subprocess and request it runs is bound to ctx
	BinDir      func(ctx context.Context) (string, error) // where the install puts the binary, when Go's rule decides it (nil when the installer — pipx — chooses and says so itself)
	// VerifyInstalled checks, after a command install succeeded and is not
	// shadowed on PATH, that the binary it wrote (BinDir/CheckBinary) is
	// what the install promised; its error is the install's. Read only
	// for a command install with a BinDir.
	VerifyInstalled func(ctx context.Context, path string) error
	// CheckStarts asks the installed binary at path (the one on PATH)
	// whether it runs at all. install-tools calls it for a tool it finds
	// installed and for one it has just installed; its error counts the
	// tool as failed. Set for scancode only (0.29.234): scc's
	// VerifyInstalled is not this, because install-tools leaves an
	// installed scc of another version alone on purpose.
	CheckStarts func(ctx context.Context, path string) error
	Description string // what the tool does
	Purpose     string // which collection phase uses it
}

// The one scc every host installs: install-tools, upgrade-tools and the
// monthly update all run SCCInstallCmd, so every host counts lines with the
// version the tool-output canaries validated (tool_output_canary_test.go)
// and an upgrade can never deliver one nobody ran them against. The pin is
// an exact module version — a release tag or a pseudo-version naming one
// commit, never @latest or a branch (TestSCCInstallIsPinnedToAValidatedVersion).
// 0.29.144 pins scc's master at commit 62ac0b03 ("4.2.0 (beta)", the build
// the production fleet runs; the module proxy names it v4.1.1-0.20261108043418-62ac0b03d79a,
// a pseudo-version, because no tag follows v4.1.0 yet): the 4.1.0
// release still counts the lines after a JS regex literal holding a quote
// (/'/g) as code. Move it to the v4.2.0 tag once scc publishes one, after a
// canary run on it. A host's Go must build scc's go line (1.26.4 at this
// commit), or the go command's default GOTOOLCHAIN=auto downloads it.
const (
	sccModule     = "github.com/boyter/scc/v4"
	sccPin        = "v4.1.1-0.20261108043418-62ac0b03d79a"
	SCCInstallCmd = "go install " + sccModule + "@" + sccPin
	// sccPinReports is what the pinned build's `scc --version` reports
	// (parseSCCVersion's reading of it); the live canary requires it.
	sccPinReports = "4.2.0 (beta)"
)

// ExternalTools returns the list of all optional tools that Aveloxis can use.
// Each tool is independently optional — if not installed, its phase is skipped.
func ExternalTools() []ExternalTool {
	return []ExternalTool{
		{
			Name:        "scc",
			CheckBinary: "scc",
			InstallCmd:  SCCInstallCmd,
			BinDir:      GoBinDir,
			// The binary must report the pinned build (0.29.144): a
			// "successful" go install that delivered another version is
			// a failed install, not an upgrade.
			VerifyInstalled: verifySCCPin,
			Description:     "Sloc Cloc and Code — counts lines of code, comments, blanks, and complexity per file per language",
			Purpose:         "Phase 4 (Analysis): populates the repo_labor table with per-file code metrics",
		},
		{
			Name:        "scorecard",
			CheckBinary: "scorecard",
			InstallCmd:  "see https://github.com/ossf/scorecard/releases",
			InstallFunc: installScorecardBinary,
			BinDir:      GoBinDir,
			Description: "OpenSSF Scorecard — evaluates open source project security practices across 18+ checks",
			Purpose:     "Phase 4b (Analysis): populates repo_deps_scorecard with security check results (Code-Review, Maintained, Vulnerabilities, etc.)",
		},
		{
			Name:        "scancode",
			CheckBinary: "scancode",
			InstallCmd:  scancodeByHandInstall,
			InstallFunc: installScancode,
			CheckStarts: checkScancodeStarts,
			Description: "ScanCode Toolkit — detects licenses, copyrights, and packages per file with precise line-level attribution",
			Purpose:     "Phase 4c (Analysis): populates aveloxis_scan.scancode_file_results with per-file license and copyright detections (runs every 30 days per repo)",
		},
	}
}

// scorecardDownloadURL builds the GitHub release download URL for a pre-built
// scorecard binary. Scorecard v5 does not expose a go-installable cmd package,
// so we download the pre-built binary from GitHub releases instead.
func scorecardDownloadURL(version, goos, goarch string) string {
	// Release assets use version without "v" prefix: scorecard_5.4.0_darwin_arm64.tar.gz
	bare := strings.TrimPrefix(version, "v")
	filename := fmt.Sprintf("scorecard_%s_%s_%s.tar.gz", bare, goos, goarch)
	return fmt.Sprintf("https://github.com/ossf/scorecard/releases/download/%s/%s", version, filename)
}

// toolFetchClient bounds each of the tool-update check's two GitHub requests
// (the release lookup and the binary download — the bound is PER request,
// so the serial pair is at most twice it). Through v0.29.67 both went
// through http.DefaultClient, which has no timeout, so a stalled connection
// at serve startup hung the check forever (batch 4a review round 11, an
// aside). The bound is the download's: scorecard_5.4.0_linux_amd64.tar.gz
// was 25,318,282 bytes on 2026-09-26 (Content-Length after the release
// redirect), and 5 minutes covers that on a 1 MB/s link with about 12×
// headroom; the lookup shares it rather than carrying a second constant.
var toolFetchClient = &http.Client{Timeout: 5 * time.Minute}

// ToolInstallBound bounds one tool's whole install or upgrade — its
// subprocesses (`go install`, pipx, pip, brew) and its requests together.
// Derived from toolFetchClient at call time (a test that swaps the client
// moves it too): the scorecard path is two serial bounded requests, so
// twice that bound; a module-proxy or PyPI stall inside a subprocess
// (batch 4a review round 12: those legs were unbounded and ctx-less, and a
// `stop serve` during the check orphaned the child) is held to the same
// budget. Shared with the install-tools and upgrade-tools commands.
func ToolInstallBound() time.Duration { return 2 * toolFetchClient.Timeout }

// runToolCommand runs one install subprocess under the caller's context
// with the whole process group killed on cancel (groupKilled) and the
// cancellation reported as the context's error, not "signal: killed"
// (execErr) — the scheduler-workers rule for every subprocess (batch 4a
// review round 13).
func runToolCommand(ctx context.Context, cmd *exec.Cmd) error {
	groupKilled(cmd)
	// In its own process group the child cannot use the controlling
	// terminal: a prompt (pip's getpass for an authenticated index, git's
	// credential prompt under `go install`) is stopped by SIGTTIN instead
	// of answered, and the operator watches ToolInstallBound() run out. The
	// two ecosystems' no-prompt variables turn a prompt into an immediate,
	// named failure (review round 14). Only those two: an ssh host-key or
	// passphrase question (git over ssh) reads /dev/tty itself and still
	// waits out the bound, as the help text says (final review F5). A Homebrew formula install never
	// reads the terminal (round 15: NONINTERACTIVE is the installer
	// script's knob, unread by `brew install`, so it is not set). A
	// caller's own environment is kept; the process environment is the
	// default os/exec would have used.
	if cmd.Env == nil {
		cmd.Env = os.Environ()
	}
	cmd.Env = append(cmd.Env, nonInteractiveEnv...)
	return execErr(ctx, cmd.Run())
}

// nonInteractiveEnv is what every tool command carries so no installer
// prompts: pip (PIP_NO_INPUT — pip still consults the keyring) and git
// (GIT_TERMINAL_PROMPT=0). Credentials must come from configuration or a
// keyring; both CLIs' help says so.
var nonInteractiveEnv = []string{"PIP_NO_INPUT=1", "GIT_TERMINAL_PROMPT=0"}

// scorecardLatestReleaseURL is the release lookup's URL; a variable so the
// bounded-fetch test can point it at a fixture.
var scorecardLatestReleaseURL = "https://api.github.com/repos/ossf/scorecard/releases/latest"

// scorecardLatestVersion fetches the latest release tag from the GitHub API.
func scorecardLatestVersion(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, scorecardLatestReleaseURL, nil)
	if err != nil {
		return "", fmt.Errorf("building the scorecard release request: %w", err)
	}
	req.Header.Set("X-GitHub-Api-Version", platform.GitHubAPIVersion) // every GitHub REST request pins the version (worklist item 15)
	resp, err := toolFetchClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("fetching latest scorecard release: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GitHub API returned %d", resp.StatusCode)
	}
	var release struct {
		TagName string `json:"tag_name"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&release); err != nil {
		return "", fmt.Errorf("decoding release JSON: %w", err)
	}
	if release.TagName == "" {
		return "", fmt.Errorf("empty tag_name in release response")
	}
	return release.TagName, nil
}

// installScorecardBinary downloads the pre-built scorecard tarball from GitHub
// releases, extracts the binary, and places it in GoBinDir().
func installScorecardBinary(ctx context.Context) error {
	version, err := scorecardLatestVersion(ctx)
	if err != nil {
		return err
	}

	url := scorecardDownloadURL(version, runtime.GOOS, runtime.GOARCH)
	dl, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("building the scorecard download request: %w", err)
	}
	resp, err := toolFetchClient.Do(dl)
	if err != nil {
		return fmt.Errorf("downloading scorecard: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download returned %d for %s", resp.StatusCode, url)
	}

	// Destination: where `go install` would put it (GoBinDir), the
	// directory install-tools names when the tool lands off PATH.
	destDir, err := GoBinDir(ctx)
	if err != nil {
		return err
	}
	// GoBinDir names where `go install` WOULD write; on a host without Go
	// that is ~/go/bin, which need not exist yet (PR #218 review A2).
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return fmt.Errorf("creating %s for scorecard: %w", destDir, err)
	}
	dest := filepath.Join(destDir, "scorecard")

	// Extract the scorecard binary from the .tar.gz archive.
	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return fmt.Errorf("decompressing tarball: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return fmt.Errorf("scorecard binary not found in tarball")
		}
		if err != nil {
			return fmt.Errorf("reading tarball: %w", err)
		}
		// The binary is typically named "scorecard" or "scorecard-<os>-<arch>".
		base := filepath.Base(hdr.Name)
		if base == "scorecard" || strings.HasPrefix(base, "scorecard-") {
			// Staged beside the destination, so the rename below never
			// crosses a filesystem — from a tmpfs /tmp it failed with
			// EXDEV (PR #218 review A2).
			tmp, err := os.CreateTemp(destDir, ".scorecard-*")
			if err != nil {
				return fmt.Errorf("creating temp file: %w", err)
			}
			defer func() { _ = os.Remove(tmp.Name()) }()

			if _, err := io.Copy(tmp, tr); err != nil {
				tmp.Close()
				return fmt.Errorf("writing scorecard binary: %w", err)
			}
			// Checked (old problem O3): a delayed write error surfaces at
			// Close, and a truncated binary must not be renamed into place.
			if err := tmp.Close(); err != nil {
				return fmt.Errorf("writing scorecard binary: %w", err)
			}

			if err := os.Chmod(tmp.Name(), 0o755); err != nil {
				return fmt.Errorf("chmod: %w", err)
			}
			if err := os.Rename(tmp.Name(), dest); err != nil {
				return fmt.Errorf("moving scorecard to %s: %w", dest, err)
			}

			fmt.Printf("scorecard %s installed to %s\n", version, dest)
			if w := shadowWarning("scorecard", dest); w != "" {
				return fmt.Errorf("%s: %w", w, ErrInstallShadowed)
			}
			return nil
		}
	}
}

// IsToolUpdateCheckDue returns true if enough time has passed since the last
// tool update check to warrant re-checking. Default interval: 30 days.
func IsToolUpdateCheckDue(lastCheck time.Time) bool {
	if lastCheck.IsZero() {
		return true
	}
	return time.Since(lastCheck) > ToolUpdateInterval
}

// CheckAndUpdateTools re-installs all installed tools: scc at its pinned
// version, the others at their latest release.
// Only runs tools that are already on PATH — does not install missing tools.
// Called on scheduler startup when the last check was > 30 days ago.
//
// The timestamp file is stored at ~/.aveloxis-tool-check to track when we last ran.
func CheckAndUpdateTools(ctx context.Context, logger *slog.Logger) {
	lastCheck := readToolCheckTimestamp()
	if !IsToolUpdateCheckDue(lastCheck) {
		return
	}

	logger.Info("checking for tool updates (monthly check)")
	updated := 0

	for _, tool := range ExternalTools() {
		if ctx.Err() != nil {
			logger.Info("tool update check interrupted — the next start re-runs it", "updated", updated)
			return // the timestamp is not written: the check is still due
		}
		// Only update tools that are already installed.
		if _, err := exec.LookPath(tool.CheckBinary); err != nil {
			continue
		}

		logger.Info("updating tool", "name", tool.Name)
		// Each tool's install is bounded (ToolInstallBound) and cancelled
		// with the caller's ctx, so a stop during the check ends the
		// subprocess instead of orphaning it (batch 4a review round 12).
		bound := ToolInstallBound()
		tctx, cancel := context.WithTimeout(ctx, bound)
		err := runToolInstall(tctx, tool)
		timedOut := errors.Is(tctx.Err(), context.DeadlineExceeded) // still readable after cancel
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				logger.Info("tool update check interrupted — the next start re-runs it", "name", tool.Name, "updated", updated)
				return
			}
			if timedOut {
				// Named for the operator (round 13: the subprocess reports
				// "signal: killed", never the deadline); the installed tool
				// keeps working at its old version and the next monthly
				// check retries.
				logger.Warn("tool update timed out — retried at the next monthly check", "name", tool.Name, "bound", bound)
				continue
			}
			logger.Warn("failed to update tool", "name", tool.Name, "error", err)
			continue
		}
		updated++
	}

	if updated > 0 {
		logger.Info("tool update check complete", "updated", updated)
	}
	writeToolCheckTimestamp(logger)
}

// RunToolInstall executes the install for a tool, preferring InstallFunc when set.
func RunToolInstall(ctx context.Context, tool ExternalTool) error {
	return runToolInstall(ctx, tool)
}

func runToolInstall(ctx context.Context, tool ExternalTool) error {
	if tool.InstallFunc != nil {
		return tool.InstallFunc(ctx)
	}
	parts := strings.Fields(tool.InstallCmd)
	cmd := exec.CommandContext(ctx, parts[0], parts[1:]...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := runToolCommand(ctx, cmd); err != nil {
		return err
	}
	// A command that installs into a known directory (scc's go install,
	// GoBinDir) succeeded, but another copy first on PATH is the one serve
	// runs — the same check scorecard's install makes (0.29.144 review F3;
	// a Homebrew scc ahead of the Go bin directory kept running 4.1.0 after
	// "ok scc upgraded"). A BinDir that cannot be resolved is an error, not
	// "not shadowed" (SR-5).
	if tool.BinDir == nil {
		return nil
	}
	dir, err := tool.BinDir(ctx)
	if err != nil {
		return fmt.Errorf("%s installed, but its install directory could not be resolved to check PATH: %w", tool.Name, err)
	}
	written := filepath.Join(dir, tool.CheckBinary)
	if w := shadowWarning(tool.CheckBinary, written); w != "" {
		return fmt.Errorf("%s: %w", w, ErrInstallShadowed)
	}
	if tool.VerifyInstalled != nil {
		return tool.VerifyInstalled(ctx, written)
	}
	return nil
}

// verifySCCPin is scc's VerifyInstalled: the binary at path must report the
// pinned build's version (sccPinReports), read by the probe the analysis
// uses to label repo_labor rows.
func verifySCCPin(ctx context.Context, path string) error {
	v, err := probeSCCVersion(ctx, path, sccVersionProbeTimeout)
	if err != nil {
		return fmt.Errorf("scc installed at %s, but its version could not be read: %w", path, err)
	}
	if v != sccPinReports {
		return fmt.Errorf("scc installed at %s reports version %q, the pin %q (%s): %w", path, v, sccPinReports, SCCInstallCmd, ErrInstallWrongVersion)
	}
	return nil
}

// toolCheckTimestampFile returns the path to the timestamp file.
func toolCheckTimestampFile() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return "/tmp/.aveloxis-tool-check"
	}
	return fmt.Sprintf("%s/.aveloxis-tool-check", home)
}

func readToolCheckTimestamp() time.Time {
	data, err := os.ReadFile(toolCheckTimestampFile())
	if err != nil {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, strings.TrimSpace(string(data)))
	if err != nil {
		return time.Time{}
	}
	return t
}

func writeToolCheckTimestamp(logger *slog.Logger) {
	if err := os.WriteFile(toolCheckTimestampFile(), []byte(time.Now().Format(time.RFC3339)), 0o644); err != nil {
		logger.Warn("failed to write tool check timestamp", "error", err)
	}
}

// installScancode is the tool-registry entry point for scancode. It
// delegates to ensureScancodeCurrent with the observed install state,
// so ALL THREE historical call paths (install-tools, the monthly
// CheckAndUpdateTools, and the upgrade-tools CLI) share one
// install/upgrade/inject implementation. v0.27.6 — see
// ensureScancodeCurrent for the divergence this unification fixes.
func installScancode(ctx context.Context) error {
	// Scancode depends on libmagic (native C library for file type detection).
	// Install it if missing.
	installLibmagicIfNeeded(ctx)

	_, lookErr := exec.LookPath("scancode")
	return ensureScancodeCurrent(ctx, lookErr == nil)
}

// EnsureScancodeCurrent is the ONE scancode install/upgrade/inject
// path (v0.27.6 unification). Semantics:
//
//   - alreadyInstalled == false → `pipx install scancode-toolkit-mini`
//     then hold pluggy at scancodePluggyPin (0.29.230, both branches and
//     the pip fallback) and inject typecode-libmagic (pip --user remains the fresh-
//     install-only fallback for hosts without pipx);
//     a failed hold is errScancodePinFailed on both branches (0.29.234),
//     returned after the injection and never followed by pip;
//   - alreadyInstalled == true  → `pipx upgrade scancode-toolkit-mini`
//     then ALWAYS re-inject (pipx upgrade may rebuild the venv,
//     dropping a prior injection). There is NO pip fallback and NO
//     bare `pipx install` on this branch.
//
// Why: pre-v0.27.6, the monthly CheckAndUpdateTools path ran
// installScancode's bare `pipx install` against an already-installed
// package, which FAILS ("already seems to be installed" — pipx
// install is not upgrade), so the injection inside the success branch
// never re-ran; the code then fell through to a bare
// `pip install --user`, creating a SECOND, UNINJECTED scancode that
// could shadow the pipx venv's binary on PATH. The standalone
// `aveloxis upgrade-tools` CLI did it correctly (pipx upgrade +
// re-inject); the monthly path had silently diverged. Both now call
// this helper, and a negative tripwire pins that the installed branch
// never regrows a bare install.
func EnsureScancodeCurrent(ctx context.Context, alreadyInstalled bool) error {
	return ensureScancodeCurrent(ctx, alreadyInstalled)
}

func ensureScancodeCurrent(ctx context.Context, alreadyInstalled bool) error {
	pipxPath, pipxErr := exec.LookPath("pipx")

	if alreadyInstalled {
		if pipxErr != nil {
			// The host this reaches is one where pip installed scancode
			// (the fresh install's fallback), so the recipe is pip's
			// (round 19; tried with real pip over an install that had
			// pluggy 1.7.0: it ends at 1.6.0 and scancode starts).
			return fmt.Errorf("scancode is installed but pipx is not on PATH — cannot upgrade in place. "+
				"If pipx installed it, put pipx on PATH and run this again. "+
				"If pip installed it, upgrade it by hand: %s", scancodePipByHandUpgrade)
		}
		return pipxUpgradeScancode(ctx, pipxPath)
	}

	// Each failure is carried to the caller (final whole-tree review F2,
	// 2026-09-28): a timed-out pipx must not fall through to pip under the
	// expired context and end in "neither pipx nor pip found", and a pip
	// that ran and failed is a failure, not an absence.
	var pipxFail error
	if pipxErr == nil {
		err := pipxFreshInstallScancode(ctx, pipxPath)
		if err == nil {
			return nil
		}
		if errors.Is(err, errScancodePinFailed) {
			// pipx installed scancode; only the hold failed. pip would
			// add a second scancode beside it. Ahead of the context
			// check (round 19): a hold that ran out of time is still
			// the hold's failure, and joining the deadline onto it made
			// install-tools print "timed out" without the retry command.
			return err
		}
		if ctx.Err() != nil {
			return fmt.Errorf("scancode install via pipx: %w", errors.Join(err, ctx.Err()))
		}
		// pipx failed on a FRESH install — fall through to pip.
		fmt.Println("pipx install failed, trying pip...")
		pipxFail = err
	}
	err := pipInstallScancodeFresh(ctx)
	switch {
	case err == nil:
		return nil
	case pipxFail != nil && errors.Is(err, errNoPip):
		return fmt.Errorf("scancode install via pipx failed and no pip is on PATH to fall back to: %w", pipxFail)
	case pipxFail != nil:
		return fmt.Errorf("scancode install failed: pipx: %w; %w", pipxFail, err)
	case errors.Is(err, errNoPip):
		return fmt.Errorf("scancode install failed: neither pipx nor pip found. Install Python 3.10+ and run: %s", scancodeByHandInstall)
	}
	return err
}

// scancodePluggyPin is the bound every scancode install holds pluggy to
// (0.29.230). scancode-toolkit-mini 32.5.0 (with plugincode 32.0.0, the newest
// of each on 2026-11-24) does not start with pluggy 1.7.0: every command,
// `scancode --version` included, ends in "ValueError: did not find any
// 'pre_scan' hooks". Tried on Python 3.12 and 3.15: 1.7.0 fails on both and
// 1.6.0 starts on both, so the cause is pluggy's version, not Python's.
// scancode's own requirement has no upper bound, so a new venv gets 1.7.0;
// the weekly tools job had failed on it since 2026-10-19. Remove the bound
// when a scancode release starts with the newest pluggy: the network canary
// workflow's allowed-to-fail scancode-unpinned job runs
// TestLiveScancodeOutputShape against an install without this bound, and
// its first green run says so (green also needs the installed scancode
// version in the canary's scancodeValidatedVersions, or the canary fails on
// that list instead); TestScancodePluggyPinIsTheSameEverywhere holds the README and the docs
// to this value; the weekly tools job installs through the binary, so it
// runs the constant itself).
const scancodePluggyPin = "pluggy<1.7"

// The by-hand commands every message of this file prints (0.29.234, review
// round 18: three messages still gave a bare `pipx install`, which builds a
// scancode that does not start). scancodePluggyHoldCmd is what
// pinScancodePluggy runs; scancodeByHandInstall is the manual install.
const (
	scancodePluggyHoldCmd = "pipx inject --force " + scancodePipxPackage + " '" + scancodePluggyPin + "'"
	scancodeByHandInstall = "pipx install " + scancodePipxPackage + " && " + scancodePluggyHoldCmd
	// scancodePipByHandUpgrade is the recipe for a scancode pip installed
	// (a host without pipx): the fallback's own command with --upgrade.
	scancodePipByHandUpgrade = "pip3 install --user --upgrade " + scancodePipxPackage + " '" + scancodePluggyPin + "'"
)

// errScancodePinFailed is the pipx branches' answer when scancode was
// installed or upgraded but the pluggy hold (scancodePluggyPin) failed
// (0.29.234, review round 18). Until then a failed hold was a printed
// warning and a nil error: install-tools printed "scancode installed" and
// exited 0 over a scancode that cannot start, against its own contract
// (installToolsReport), and the monthly update counted the tool as updated.
// ensureScancodeCurrent passes it up without trying pip, which would leave a
// second scancode beside the pipx one.
var errScancodePinFailed = errors.New("scancode is installed, but holding pluggy at " + scancodePluggyPin + " failed")

// errNoPip is pipInstallScancodeFresh's answer when neither pip3 nor pip is
// on PATH — an absence, told apart from a pip that ran and failed.
var errNoPip = errors.New("neither pip3 nor pip is on PATH")

// pipxUpgradeScancode is the installed-branch implementation:
// `pipx upgrade` (never `pipx install`, which fails on an installed
// package) followed by an UNCONDITIONAL typecode-libmagic re-inject
// — pipx upgrade may have rebuilt the venv, losing a prior injection.
// The re-inject failure is non-fatal (degraded-but-functional).
func pipxUpgradeScancode(ctx context.Context, pipxPath string) error {
	fmt.Printf("Upgrading %s via pipx...\n", scancodePipxPackage)
	cmd := exec.CommandContext(ctx, pipxPath, "upgrade", scancodePipxPackage)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := runToolCommand(ctx, cmd); err != nil {
		return fmt.Errorf("pipx upgrade %s: %w (if scancode was installed via `pip install --user` rather than pipx, "+
			"uninstall it and run `aveloxis install-tools` to move it into a pipx venv)",
			scancodePipxPackage, err)
	}
	// 0.29.230: hold pluggy below the version scancode cannot start with
	// (scancodePluggyPin). A failed hold is reported after the injection
	// below is tried (0.29.234, scancodePinFailure). When the hold failed
	// because the context ended, the injection does not run either.
	pinErr := pinScancodePluggy(ctx, pipxPath, scancodePipxPackage)
	if err := injectTypecodeLibmagic(ctx, pipxPath, scancodePipxPackage); err != nil {
		fmt.Printf("warning: typecode-libmagic re-injection failed: %v\n", err)
		fmt.Println("  scancode upgrade succeeded; the libmagic UserWarning may continue to print.")
		fmt.Println("  to retry: pipx inject scancode-toolkit-mini typecode-libmagic")
	}
	return scancodePinFailure(pinErr)
}

// checkScancodeStarts is scancode's CheckStarts: `scancode --version` must
// exit 0. 0.29.234 (operator, 2026-11-25). A scancode on PATH was "already
// installed" to install-tools whether or not it could run, so after a hold
// that failed, timed out or was interrupted, the next `aveloxis
// install-tools && aveloxis start all` exited 0 and started over a scancode
// that cannot start; three review rounds (18 to 20) each found that from
// another side. The check asks the one question all of them reduce to, and
// it also catches the next dependency that breaks start-up the way pluggy
// 1.7.0 did. The error carries scancode's own last line and both repairs
// for the known cause. An ended context is returned as the context's error:
// a stop is not a verdict on scancode.
func checkScancodeStarts(ctx context.Context, path string) error {
	out := &tailBuffer{cap: scancodeStderrTailBytes}
	cmd := exec.CommandContext(ctx, path, "--version")
	cmd.Stdout = out
	cmd.Stderr = out
	err := runToolCommand(ctx, cmd)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	last := ""
	for _, line := range strings.Split(out.String(), "\n") {
		if l := strings.TrimSpace(line); l != "" {
			last = l
		}
	}
	return fmt.Errorf("scancode at %s does not start (`scancode --version`: %v; its last line: %q). "+
		"If that line names 'pre_scan' hooks, its pluggy is too new: run %s if pipx installed scancode, or %s if pip did. "+
		"For any other cause, run `scancode --version` yourself for the whole output",
		path, err, last, scancodePluggyHoldCmd, scancodePipByHandUpgrade)
}

// CheckToolStarts runs a tool's CheckStarts on the binary PATH resolves to;
// nil for a tool without one.
func CheckToolStarts(ctx context.Context, tool ExternalTool, path string) error {
	if tool.CheckStarts == nil {
		return nil
	}
	return tool.CheckStarts(ctx, path)
}

// scancodePinFailure turns a failed pluggy hold into the error both pipx
// branches return (errScancodePinFailed), nil for a hold that succeeded. It
// says what will not work and the one command that repairs it. A venv built
// before pluggy 1.7.0 still starts after a failed hold, so the message tells
// the operator how to find out which case this is.
func scancodePinFailure(pinErr error) error {
	if pinErr == nil {
		return nil
	}
	return fmt.Errorf("%w (%v): scancode does not start with pluggy 1.7.0 (ValueError: did not find any 'pre_scan' hooks). "+
		"Check with `scancode --version`. To retry the hold: %s, or `aveloxis upgrade-tools`. "+
		"A rerun of `aveloxis install-tools` does not retry it: it reports whether the installed scancode starts",
		errScancodePinFailed, pinErr, scancodePluggyHoldCmd)
}

// pipxFreshInstallScancode installs scancode into a new pipx venv and
// injects typecode-libmagic.
//
// We install scancode-toolkit-mini instead of the full scancode-toolkit to
// avoid native C dependency issues (pyicu, intbitset) that require pkg-config,
// ICU development libraries, and a compatible C compiler. The mini package
// has full license/copyright/package detection — it only omits advanced archive
// extraction and Unicode normalization features we don't need (we scan
// already-extracted code checkouts).
func pipxFreshInstallScancode(ctx context.Context, pipxPath string) error {
	fmt.Printf("Installing %s via pipx...\n", scancodePipxPackage)
	cmd := exec.CommandContext(ctx, pipxPath, "install", scancodePipxPackage)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := runToolCommand(ctx, cmd); err != nil {
		return err
	}
	// 0.29.230: hold pluggy below the version scancode cannot start with
	// (scancodePluggyPin). A failed hold is reported after the injection
	// below is tried (0.29.234, scancodePinFailure). When the hold failed
	// because the context ended, the injection does not run either.
	pinErr := pinScancodePluggy(ctx, pipxPath, scancodePipxPackage)
	// v0.23.6: inject typecode-libmagic into the freshly-built
	// venv. Without this, every scancode run emits the
	// libmagic UserWarning that dominated the 2026-05-21
	// stderr noise. Non-fatal: if injection fails (custom pipx
	// configuration, network blocked, etc.) the install still
	// succeeds — the warning continues to print but scancode
	// still works.
	if err := injectTypecodeLibmagic(ctx, pipxPath, scancodePipxPackage); err != nil {
		fmt.Printf("warning: typecode-libmagic injection failed: %v\n", err)
		fmt.Println("  scancode still works; the libmagic UserWarning will continue to print.")
		fmt.Println("  to retry: pipx inject scancode-toolkit-mini typecode-libmagic")
	}
	return scancodePinFailure(pinErr)
}

// pipInstallScancodeFresh is the FRESH-INSTALL-ONLY pip fallback for
// hosts without pipx. Deliberately unreachable from the installed
// branch (v0.27.6): running it against a host that already has
// scancode creates a second, uninjected copy that can shadow the pipx
// venv's binary — the exact regression vector the monthly updater had.
func pipInstallScancodeFresh(ctx context.Context) error {
	var lastErr error
	found := false
	for _, pip := range []string{"pip3", "pip"} {
		pipPath, err := exec.LookPath(pip)
		if err != nil {
			continue
		}
		found = true
		if ctx.Err() != nil {
			break // the bound expired on the previous pip: its error says so
		}
		fmt.Printf("Installing %s via %s --user...\n", scancodePipxPackage, pip)
		// One pip command for scancode and the pluggy bound (0.29.230), so
		// pip resolves them together.
		cmd := exec.CommandContext(ctx, pipPath, "install", "--user", scancodePipxPackage, scancodePluggyPin)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		err = runToolCommand(ctx, cmd)
		if err == nil {
			// pip --user installs to a platform-specific bin dir that
			// may not be on PATH. Detect it and add to shell profile.
			if _, lookErr := exec.LookPath("scancode"); lookErr != nil {
				ensurePythonUserBinOnPath(ctx)
			}
			return nil
		}
		lastErr = fmt.Errorf("%s install --user %s: %w", pip, scancodePipxPackage, err)
	}
	if lastErr != nil {
		return lastErr
	}
	if err := ctx.Err(); err != nil && found {
		// A pip was found but the bound was spent before it ran (round 2
		// F5: a stalled `brew install libmagic` first): a timeout. With no
		// pip at all it is an absence whatever the clock says (round 3).
		return fmt.Errorf("scancode install via pip: %w", err)
	}
	return errNoPip
}

// pinScancodePluggy runs `pipx inject --force <pkg> 'pluggy<1.7'`
// (scancodePluggyPin has the reason). --force because pluggy is already in
// the venv as scancode's own dependency, and without it pipx refuses
// ("already seems to be injected"). pipx records the injected requirement
// with its bound, so `pipx upgrade` and a venv rebuilt by `pipx reinstall`
// keep it (tried with pipx 1.18.16: 1.6.0 after each). Safe to repeat.
func pinScancodePluggy(ctx context.Context, pipxPath, scancodePkg string) error {
	fmt.Printf("Holding pluggy at %s in the %s venv...\n", scancodePluggyPin, scancodePkg)
	cmd := exec.CommandContext(ctx, pipxPath, "inject", "--force", scancodePkg, scancodePluggyPin)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return runToolCommand(ctx, cmd)
}

// injectTypecodeLibmagic (v0.23.6) runs `pipx inject scancode-toolkit-mini
// typecode-libmagic` to add the Python libmagic binding to scancode's venv.
//
// Without this injection, scancode's typecode subsystem falls back to the
// system libmagic shared library, which emits this UserWarning on every
// scan invocation:
//
//	/home/.../typecode/magic2.py:197: UserWarning: System libmagic found
//	in typical location is used. Install instead a typecode-libmagic
//	plugin for best support.
//
// The warning is harmless but it dominated the v0.23.3 stderr-capture
// output (the entire 252-byte buffer was just this one line), making it
// impossible to see real scancode errors. v0.23.4 introduced the
// salvage-on-exit-1 path; v0.23.6 eliminates the warning at install time.
//
// Idempotent: `pipx inject` is a no-op when the package is already
// injected into the target venv. Safe to call multiple times.
//
// Returns nil on success, an error otherwise. Callers should treat
// injection failure as a warning, NOT a fatal install error — operators
// with custom pipx configurations or air-gapped networks may legitimately
// fail this step, and the scancode install itself remains functional.
//
// Reached through EnsureScancodeCurrent, also by the v0.23.6 `aveloxis
// upgrade-tools` command in cmd/aveloxis/upgrade_tools_cmd.go.
func injectTypecodeLibmagic(ctx context.Context, pipxPath, scancodePkg string) error {
	fmt.Printf("Injecting typecode-libmagic into %s venv...\n", scancodePkg)
	cmd := exec.CommandContext(ctx, pipxPath, "inject", scancodePkg, "typecode-libmagic")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return runToolCommand(ctx, cmd)
}

// installLibmagicIfNeeded installs the libmagic native library if it's not
// already available. Scancode uses it for file type detection.
//   - macOS: brew install libmagic
//   - Debian/Ubuntu: apt-get install libmagic1
//   - RHEL/CentOS: yum install file-libs
func installLibmagicIfNeeded(ctx context.Context) {
	// Quick check: if libmagic is loadable, we're good.
	// The file command uses libmagic, so checking for it is a reasonable proxy.
	// On macOS, Homebrew installs to /opt/homebrew/lib or /usr/local/lib.
	if runtime.GOOS == "darwin" {
		if _, err := exec.LookPath("brew"); err == nil {
			// Check if already installed via brew.
			check := exec.CommandContext(ctx, "brew", "list", "libmagic")
			groupKilled(check)
			if check.Run() != nil {
				if ctx.Err() != nil {
					return // the probe failed because the walk was cancelled, not because libmagic is missing (round 15)
				}
				fmt.Println("Installing libmagic via Homebrew (required by scancode)...")
				cmd := exec.CommandContext(ctx, "brew", "install", "libmagic")
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
				if err := runToolCommand(ctx, cmd); err != nil {
					fmt.Printf("  Warning: brew install libmagic failed: %v\n", err)
				}
			}
		}
	} else {
		// On Linux, check for the shared library.
		if _, err := os.Stat("/usr/lib/x86_64-linux-gnu/libmagic.so.1"); err != nil {
			if _, err := os.Stat("/usr/lib64/libmagic.so.1"); err != nil {
				fmt.Println("  Note: libmagic may need to be installed (apt-get install libmagic1 or yum install file-libs)")
			}
		}
	}
}

// ensurePythonUserBinOnPath detects the Python user bin directory and appends
// a PATH export to the user's shell profile if it's not already there.
func ensurePythonUserBinOnPath(ctx context.Context) {
	// Determine the Python user bin directory.
	var binDir string
	for _, py := range []string{"python3", "python"} {
		pyPath, err := exec.LookPath(py)
		if err != nil {
			continue
		}
		probe := exec.CommandContext(ctx, pyPath, "-m", "site", "--user-base")
		groupKilled(probe)
		out, err := probe.Output()
		if err == nil {
			binDir = filepath.Join(strings.TrimSpace(string(out)), "bin")
			break
		}
	}
	if binDir == "" {
		fmt.Println("  Could not determine Python user bin directory.")
		return
	}

	// Find the shell profile to update.
	home, err := os.UserHomeDir()
	if err != nil {
		fmt.Printf("  Add to your shell profile: export PATH=\"%s:$PATH\"\n", binDir)
		return
	}

	shell := os.Getenv("SHELL")
	var profile string
	switch {
	case strings.HasSuffix(shell, "zsh"):
		profile = filepath.Join(home, ".zshrc")
	case strings.HasSuffix(shell, "bash"):
		// Prefer .bash_profile on macOS, .bashrc on Linux.
		profile = filepath.Join(home, ".bash_profile")
		if _, err := os.Stat(profile); err != nil {
			profile = filepath.Join(home, ".bashrc")
		}
	default:
		profile = filepath.Join(home, ".profile")
	}

	// Check if the line is already present.
	exportLine := fmt.Sprintf("export PATH=\"%s:$PATH\"", binDir)
	existing, err := os.ReadFile(profile)
	if err == nil && strings.Contains(string(existing), binDir) {
		// Already in profile — just not active in this session.
		fmt.Printf("  %s is already in %s but not in this session's PATH.\n", binDir, profile)
		fmt.Printf("  Run: source %s\n", profile)
		return
	}

	// Append to profile.
	f, err := os.OpenFile(profile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		fmt.Printf("  Could not update %s: %v\n", profile, err)
		fmt.Printf("  Add manually: %s\n", exportLine)
		return
	}
	_, err = fmt.Fprintf(f, "\n# Added by aveloxis install-tools for scancode\n%s\n", exportLine)
	if cerr := f.Close(); err == nil {
		err = cerr // old problem O3: a delayed write error surfaces at Close
	}
	if err != nil {
		fmt.Printf("  Could not write to %s: %v\n", profile, err)
		fmt.Printf("  Add manually: %s\n", exportLine)
		return
	}

	fmt.Printf("  Added Python user bin to %s\n", profile)
	fmt.Printf("  Run: source %s\n", profile)
}

// goEnvValues is the ONE `go env` probe (SR-17; 0.29.133's review folded the
// go-module closure's onto GoBinDir's): the installed toolchain answers,
// whatever module the process sits in (round 18 of v0.29.57: under
// GOTOOLCHAIN=auto a newer go line in the cwd's go.mod made the probe
// download a toolchain, or fail offline), the process group is killed on
// stop, and the answer is exactly one line per name, each possibly empty
// (trimming every trailing newline made "GOBIN\n\n" — an empty GOPATH —
// one line). An exit error carries the toolchain's stderr.
func goEnvValues(ctx context.Context, goBin string, names ...string) ([]string, error) {
	probe := exec.CommandContext(ctx, goBin, append([]string{"env"}, names...)...)
	groupKilled(probe)
	probe.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	out, err := probe.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return nil, fmt.Errorf("go env %s: %w: %s", strings.Join(names, " "), execErr(ctx, err), strings.TrimSpace(string(exitErr.Stderr)))
		}
		return nil, fmt.Errorf("go env %s: %w", strings.Join(names, " "), execErr(ctx, err))
	}
	lines := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
	if len(lines) != len(names) {
		return nil, fmt.Errorf("go env %s answered %q; want %d lines", strings.Join(names, " "), out, len(names))
	}
	return lines, nil
}

// GoBinDir is where `go install` puts binaries (batch 4a review rounds
// 16–17). cmd/go reads GOBIN and GOPATH from its env file (`go env -w`) as
// well as the process environment, so when go is on PATH the answer is `go
// env GOBIN GOPATH`'s; without go (scorecard's installer needs none) the
// environment rule stands in: GOBIN, else the first GOPATH entry's bin,
// else ~/go/bin. A directory that is not absolute is an error — `go
// install` refuses it, and a relative PATH entry cannot be exported
// usefully (exec.LookPath rejects binaries found through one).
func GoBinDir(ctx context.Context) (string, error) {
	gobin, gopath := os.Getenv("GOBIN"), os.Getenv("GOPATH")
	if goPath, err := exec.LookPath("go"); err == nil {
		values, err := goEnvValues(ctx, goPath, "GOBIN", "GOPATH")
		if err != nil {
			return "", err
		}
		gobin, gopath = values[0], values[1]
	}
	dir := gobin
	if dir == "" && gopath != "" {
		dir = filepath.Join(filepath.SplitList(gopath)[0], "bin")
	}
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("cannot determine home directory: %w", err)
		}
		dir = filepath.Join(home, "go", "bin")
	}
	if !filepath.IsAbs(dir) {
		return "", fmt.Errorf("the Go binary directory %q is not absolute (GOBIN or the first GOPATH entry) — go install refuses it", dir)
	}
	return dir, nil
}

// ErrInstallShadowed marks an install that wrote its copy while PATH
// resolves the tool to another one (final whole-tree review F3,
// 2026-09-28): the write succeeded, but serve keeps running the other copy,
// so upgrade-tools, install-tools and the monthly check each count it a
// failure — the error text names both paths.
var ErrInstallShadowed = errors.New("installed copy is shadowed on PATH")

// ErrInstallWrongVersion marks an install that succeeded but wrote a version
// other than the one it pins (0.29.144, scc).
var ErrInstallWrongVersion = errors.New("installed copy is not the pinned version")

// shadowWarning says when PATH resolves name to a copy other than the one
// just written (round 17: before v0.29.68 scorecard went to GOPATH/bin
// whatever GOBIN said, so an upgrade into GoBinDir can leave the old copy
// first on PATH — serve would keep running it while the upgrade reported
// success). Empty when the written copy is the one PATH finds, or none is.
// The text is wrapped as ErrInstallShadowed, so it carries no "warning:"
// prefix (PR #218 review A3: callers printed "failed: warning: ...").
func shadowWarning(name, written string) string {
	found, err := exec.LookPath(name)
	if err != nil {
		return ""
	}
	if a, errA := filepath.EvalSymlinks(found); errA == nil {
		found = a
	}
	w := written
	if b, errB := filepath.EvalSymlinks(written); errB == nil {
		w = b
	}
	if found == w {
		return ""
	}
	// Another spelling of the same file is not a shadow: a hard link, or a
	// PATH entry differing only in case on a case-insensitive filesystem
	// (macOS's default APFS).
	if a, errA := os.Stat(found); errA == nil {
		if b, errB := os.Stat(w); errB == nil && os.SameFile(a, b) {
			return ""
		}
	}
	return fmt.Sprintf("%s was written to %s, but %s is first on PATH — remove the older copy or reorder PATH, or serve keeps running it", name, written, found)
}

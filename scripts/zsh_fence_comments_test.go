// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Shell examples and a default zsh (summary/70 5.11 group D; review rounds
// 22 and 23, decided as a class there). The docs' shell fences are written
// for a shell that reads "#" as a comment. An interactive zsh with default
// options (the macOS shell; no interactive_comments) reads a "#" line as a
// command instead, and a pasted fence is parsed whole: one comment line the
// parser refuses makes zsh refuse the whole fence, and nothing in it runs.
// Round 23 found six such fences. This tripwire holds the class at zero:
// no comment line in a bash, sh, shell, zsh or console fence of README.md
// or docs/ may be one zsh refuses (zshCommentRun says which), and
// TestZshRefusalRuleMatchesZsh checks that rule against zsh itself where
// zsh is installed.

// shellFenceLangs are the fence languages pasted into a shell.
var shellFenceLangs = map[string]bool{"bash": true, "sh": true, "shell": true, "zsh": true, "console": true}

// zshReservedAfterSeparator are the words zsh's parser refuses in command
// position, after a ";", "&", "|" or a line's end, in a line that is not
// their construct.
var zshReservedAfterSeparator = map[string]bool{
	"then": true, "do": true, "done": true, "fi": true, "else": true, "elif": true, "esac": true,
}

// zshCommentRun reads a run of "#" lines (one line, or several joined by
// newlines while a parenthesis or a quote is open across them, as zsh reads
// a paste) the way an interactive zsh with default options parses it, and
// reports whether zsh refuses it at parse time (and with it the whole pasted
// fence), and why; open is a parenthesis still open at the run's end (zsh
// then reads the lines after it into the group, and a paste waits).
//
// The rule, measured against zsh 5.9 (-f -i -n): an unpaired quote at the
// run's end; a history reference ("!" followed by anything but a blank, "="
// or "("); a ")" with no "("; a ";" or "&" inside parentheses; a reserved
// word (then, do, done, fi, else, elif, esac) right after a ";", "&", "|"
// or a line's end; a "}" that ends a word (followed by a blank, a
// separator, ")" or the end) and closes no "{" of the same word ("a }",
// "a}", "{x => 0}" across two words; "{a,b}" is a brace expansion). A glob that matches nothing ("(see above)", "[b]") is
// refused when the line RUNS, alone, and is not this class: the rest of the
// fence runs.
func zshCommentRun(text string) (refused bool, why string, open bool) {
	st := zshLexState{}
	st.feed(text)
	if st.refusal != "" {
		return true, st.refusal, false
	}
	if st.inSingle || st.inDouble {
		return true, "an unpaired quote", false
	}
	return false, "", st.depth > 0
}

// zshLexState is where a run's reading stands.
type zshLexState struct {
	inSingle, inDouble bool
	depth              int
	afterSeparator     bool
	// wordBraces counts the "{" opened in the current word.
	wordBraces int
	// refusal is the first reason zsh refuses the text read so far; the
	// reading goes on past it, so that a run is still taken whole.
	refusal string
}

// stillOpen reports whether a run must take the next "#" line: a
// parenthesis or a quote is open.
func (st *zshLexState) stillOpen() bool { return st.depth > 0 || st.inSingle || st.inDouble }

func (st *zshLexState) feed(text string) {
	refuse := func(why string) {
		if st.refusal == "" {
			st.refusal = why
		}
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		switch {
		case st.inSingle:
			if c == '\'' {
				st.inSingle = false
			}
			continue
		case c == '\\' && i+1 < len(text):
			i++
			st.afterSeparator = false
			continue
		case c == '\'' && !st.inDouble:
			st.inSingle = true
			st.afterSeparator = false
			continue
		case c == '"':
			st.inDouble = !st.inDouble
			st.afterSeparator = false
			continue
		}
		if c == '!' && i+1 < len(text) && !strings.ContainsRune(" \t\n=(", rune(text[i+1])) {
			refuse(fmt.Sprintf("a history reference %q", text[i:i+2]))
		}
		if st.inDouble {
			continue
		}
		if strings.IndexByte(" \t\n;&|()", c) >= 0 {
			st.wordBraces = 0
		}
		switch c {
		case '{':
			st.wordBraces++
			st.afterSeparator = false
		case '}':
			if st.wordBraces > 0 {
				st.wordBraces--
			} else if i+1 == len(text) || strings.IndexByte(" \t\n;&|)", text[i+1]) >= 0 {
				refuse("a \"}\" that closes no \"{\" of its word")
			}
			st.afterSeparator = false
		case '(':
			st.depth++
			st.afterSeparator = false
		case ')':
			st.depth--
			if st.depth < 0 {
				refuse("a \")\" with no \"(\"")
				st.depth = 0
			}
			st.afterSeparator = false
		case ';', '&', '|':
			if st.depth > 0 && c != '|' {
				refuse(fmt.Sprintf("%q inside parentheses", string(c)))
			}
			st.afterSeparator = true
		case '\n':
			st.afterSeparator = true
		case ' ', '\t':
		default:
			if st.afterSeparator {
				j := i
				for j < len(text) && !strings.ContainsRune(" \t\n;&|(){}", rune(text[j])) {
					j++
				}
				if zshReservedAfterSeparator[text[i:j]] {
					refuse(fmt.Sprintf("%q after a separator", text[i:j]))
				}
				if j > i {
					i = j - 1
				}
			}
			st.afterSeparator = false
		}
	}
}

// fenceCommentRun is a run of comment lines of a shell fence: one line, or
// several while a parenthesis or a quote stays open across them.
type fenceCommentRun struct {
	file string
	line int // the first line's number
	text string
}

var fenceOpen = regexp.MustCompile("^\\s*(```+|~~~+)\\s*([A-Za-z0-9_+-]*)")

// docsMarkdownFiles returns README.md and every markdown file under docs/
// (the built site left out), as absolute paths, with the repository root.
func docsMarkdownFiles(t *testing.T) (root string, files []string) {
	t.Helper()
	root = srctest.Root(t)
	files = []string{filepath.Join(root, "README.md")}
	err := filepath.WalkDir(filepath.Join(root, "docs"), func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == "_build" {
			return filepath.SkipDir
		}
		if !d.IsDir() && strings.HasSuffix(p, ".md") {
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return root, files
}

// shellFenceComments returns every comment run of every shell fence in
// README.md and the markdown under docs/ (the built site left out), and
// how many fences were read.
func shellFenceComments(t *testing.T) ([]fenceCommentRun, int) {
	t.Helper()
	root, files := docsMarkdownFiles(t)
	var out []fenceCommentRun
	fences := 0
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		rel := filepath.ToSlash(must(filepath.Rel(root, f)))
		marker, shell := "", false
		var run *fenceCommentRun
		var st zshLexState
		flush := func() {
			if run != nil {
				out = append(out, *run)
			}
			run, st = nil, zshLexState{}
		}
		for i, line := range strings.Split(string(b), "\n") {
			if m := fenceOpen.FindStringSubmatch(line); m != nil {
				flush()
				if marker == "" {
					marker, shell = m[1], shellFenceLangs[m[2]]
					if shell {
						fences++
					}
				} else if strings.HasPrefix(strings.TrimSpace(line), marker) {
					marker, shell = "", false
				}
				continue
			}
			text := strings.TrimSpace(line)
			if marker == "" || !shell || !strings.HasPrefix(text, "#") {
				flush()
				continue
			}
			if run != nil && st.stillOpen() {
				run.text += "\n" + text
			} else {
				flush()
				run = &fenceCommentRun{rel, i + 1, text}
			}
			st.feed(text + "\n")
		}
		flush()
	}
	return out, fences
}

// No comment line of a shell fence is one a default interactive zsh refuses.
func TestShellFenceCommentsPasteIntoADefaultZsh(t *testing.T) {
	runs, fences := shellFenceComments(t)
	// The denominator: the fences and comment runs read (round 22 counted
	// 219 comment lines).
	srctest.MinCount(t, "shell fences read", fences, 100)
	srctest.MinCount(t, "comment runs in shell fences", len(runs), 200)
	for _, r := range runs {
		refused, why, open := zshCommentRun(r.text)
		switch {
		case refused:
			t.Errorf("%s:%d: a default interactive zsh refuses this comment (%s), and with it the whole fence when pasted: %q — reword it (no parentheses holding \";\" or \"&\", no \"!\" before a word, no reserved word after \";\", quotes paired)", r.file, r.line, why, r.text)
		case open:
			t.Errorf("%s:%d: this comment leaves a \"(\" open, so a default interactive zsh reads the fence's next lines into it and a paste waits: %q — close it on a comment line", r.file, r.line, r.text)
		}
	}
}

// zshCalibration are runs whose verdict was read from zsh 5.9 (-f -i -n):
// true is refused at parse time.
var zshCalibration = map[string]bool{
	"# (foo) bar": false, "# word(foo)": false, "# a (b, c)": false, "# a (b | c)": false,
	"# a (b & c)": true, "# a (b; c)": true, "# a (b c) d.": false, "# a; then b": true,
	"# a; do b": true, "# a; done": true, "# a; fi": true, "# a; else b": true, "# a; esac": true,
	"# a; }": true, "# a { b; }": true, "# wow!": false, "# wow! now": false, "# wow!)": true,
	"# !x": true, "# a != b": false, "# (a) (b)": false, "# x (y (z))": false, "# a; b": false,
	"# a && b": false, "# a || b": false, "# see (above):": false, "# a ((b))": false,
	"# a b)": true, "# a; (b)": false, "# a ;then": true, "# if x; then y; fi": true,
	"# a (b's)": true, "# a [b] c": false, "# x {a,b}": false, "# a (~b)": false,
	"# a | then": true, "# a && done": true, "# don't": true, `# say "hi`: true, `# say "a (b; c)"`: false,
	"# it's 'a (b; c)'": true, "# (a, b; c)": true, "# a\\; then": false,
	"# a (b\n# c)": false, "# a (b;\n# c)": true, "# x (v1; it logged\n# columns yet). Release": true,
	"# (skipped with a WARN while\n# duplicates remain)": false, "# it's\n# Bob's": false,
	"# a }": true, "# a}": true, "# a } b": true, "# a }x": false, `# "}"`: false, "# '}'": false,
	"# x {qr(^p) => 0};": true, "# a = { b };": true, "# a { b": false, "# a {": false, "# $n{x} = 1": false,
}

// The rule against its recorded calibration: the verdicts read from zsh
// (zshCalibration), checked with no zsh installed, so a runner without zsh
// still catches a change to the rule (review round 1 of 0.29.297, C4: the
// check sat after the zsh skip). Only the live comparison below needs zsh.
func TestZshRefusalRuleMatchesItsRecordedCalibration(t *testing.T) {
	checked := 0
	for run, want := range zshCalibration {
		checked++
		if got, _, _ := zshCommentRun(run); got != want {
			t.Errorf("calibration %q: the rule says refused=%v, recorded from zsh %v", run, got, want)
		}
	}
	srctest.MinCount(t, "calibration runs checked", checked, 53)
}

// The rule against zsh itself: every calibration run and every comment run
// of the docs' shell fences, read by zsh started with -f (no startup
// files), -i (interactive: "#" is not a comment) and -n (it parses and runs
// NOTHING, so no line of the docs is executed). zsh refuses a run when it
// reports a parse error, an unmatched quote or a history event it cannot
// find. A run that leaves a "(" open is not compared: zsh waits for the
// rest of the group and says nothing at the end of its input (the ratchet
// above refuses such a run in the docs).
func TestZshRefusalRuleMatchesZsh(t *testing.T) {
	// The recorded calibration needs no zsh, and is checked where zsh is
	// not (TestZshRefusalRuleMatchesItsRecordedCalibration).
	zsh, err := exec.LookPath("zsh")
	if err != nil {
		t.Skip("zsh is not installed: the rule is checked against it where it is")
	}
	verdict := func(run string) (bool, string) {
		t.Helper()
		cmd := exec.Command(zsh, "-f", "-i", "-n")
		cmd.Dir = t.TempDir()
		cmd.Stdin = strings.NewReader(run + "\n")
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		_ = cmd.Run() // its status is the last line's; the messages say what was refused
		s := out.String()
		for _, refusal := range []string{"parse error", "event not found", "unmatched"} {
			if i := strings.Index(s, "zsh: "+refusal); i >= 0 {
				return true, strings.SplitN(s[i:], "\n", 2)[0]
			}
		}
		return false, ""
	}
	compared := 0
	check := func(where, run string) {
		got, why, open := zshCommentRun(run)
		if open {
			return
		}
		compared++
		if want, said := verdict(run); got != want {
			t.Errorf("%s: %q — the rule says refused=%v (%s), zsh says refused=%v (%s)", where, run, got, why, want, said)
		}
	}
	for run := range zshCalibration {
		check("calibration", run)
	}
	runs, _ := shellFenceComments(t)
	for _, r := range runs {
		check(fmt.Sprintf("%s:%d", r.file, r.line), r.text)
	}
	srctest.MinCount(t, "comment runs compared with zsh", compared, 200)
}

// Comments after a command (0.30.4's documentation test). A default
// interactive zsh reads a "#" after a command as more arguments, not as a
// comment: "aveloxis recollect URL URL   # batch" asks for two more
// repositories, named "#" and "batch". So no command line of a shell fence
// carries a comment after the command; the comment goes on its own line
// above it, where TestShellFenceCommentsPasteIntoADefaultZsh holds what such
// a line may contain.

// hasTrailingComment reports whether a command line of a shell fence
// carries a comment after its command. The rule is the shared one,
// srctest.StripShellComment (an unquoted "#" that starts a word: after a
// blank or an operator; quotes and backslash escapes tracked; checked
// against bash in TestStripShellComment), so it is not spelled twice
// (SR-12, SR-17). A comment line is not a command line here.
func hasTrailingComment(line string) bool {
	return srctest.StripShellComment(line) != line
}

// fenceLine is one command line of a shell fence.
type fenceLine struct {
	file string
	line int
	text string
}

// heredocStart finds a here-document on a command line: "<<" (or "<<-"), then
// a delimiter word that starts with a letter or "_", bare or quoted ("<<EOF",
// "<<-'EOF'", "<< \"EOF\"", "<<\EOF", "<<END-OF-DATA", "cat<<EOF"). A
// here-string ("<<<") is not one, and neither is a shift by a number
// ("$((1<<3))"). The splitter does not model the shell's quoting or
// arithmetic: a "<<" it misreads (a shift by a name, a quoted "a<<b") opens a
// here-document whose delimiter does not come, and that is reported
// (unclosed). It goes unseen only if a line holding only the misread word
// (white space around it allowed: the line is compared after
// strings.TrimSpace) follows in the same fence, which then closes it.
var heredocStart = regexp.MustCompile(`(?:^|[^<])<<-?\s*['"\\]?([A-Za-z_][A-Za-z0-9_-]*)['"]?`)

// shellFenceCommandLines returns the command lines of the shell fences of
// one markdown file: not comment lines, not blank, not a here-document's
// body (its text is data, where "#" is not a comment); how many shell
// fences it read; and the lines that opened a here-document which did not
// close before its fence ended (a misread line: its fence's later lines
// were not read).
func shellFenceCommandLines(rel, content string) (lines []fenceLine, fences int, unclosed []fenceLine) {
	marker, shell, heredoc := "", false, ""
	var opened fenceLine
	for i, line := range strings.Split(content, "\n") {
		// A fence's closing marker ends the fence even inside a here-document
		// whose delimiter never came: markdown ends it there, so the page's
		// later fences are still read, and the here-document is reported.
		if m := fenceOpen.FindStringSubmatch(line); m != nil && marker != "" && strings.HasPrefix(strings.TrimSpace(line), marker) {
			if heredoc != "" {
				unclosed = append(unclosed, opened)
			}
			marker, shell, heredoc = "", false, ""
			continue
		}
		if heredoc != "" {
			if strings.TrimSpace(line) == heredoc {
				heredoc = ""
			}
			continue
		}
		if m := fenceOpen.FindStringSubmatch(line); m != nil {
			if marker == "" {
				marker, shell = m[1], shellFenceLangs[m[2]]
				if shell {
					fences++
				}
			}
			continue
		}
		text := strings.TrimSpace(line)
		if marker == "" || !shell || text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fl := fenceLine{rel, i + 1, line}
		lines = append(lines, fl)
		// A "<<" in the line's comment is not one (srctest.StripShellComment,
		// the shared rule).
		if m := heredocStart.FindStringSubmatch(srctest.StripShellComment(line)); m != nil {
			heredoc, opened = m[1], fl
		}
	}
	if heredoc != "" {
		unclosed = append(unclosed, opened)
	}
	return lines, fences, unclosed
}

// The shared rule, as this ratchet uses it, against planted lines, each
// with the answer bash gives.
func TestTrailingCommentRuleReadsQuotesEscapesAndWords(t *testing.T) {
	cases := map[string]bool{
		"aveloxis stop serve   # stop only the scheduler": true,
		"a\t# b":                    true,
		"a '#' b":                   false,
		`a "x # y"`:                 false,
		`x="a # b" # c`:             true,
		"echo $#":                   false,
		"echo ${#x}":                false,
		"a#b":                       false,
		`a \# b`:                    false,
		`a 'it''s' # c`:             true,
		`a "say \"#\" now"`:         false,
		"curl http://h/page#frag":   false,
		"a 'x' # it's":              true,
		`psql -c "SELECT 1 # 2" db`: false,
		// Only the escape rule gives these: an escaped quote neither ends
		// a string nor opens one.
		`a "x \" # y"`: false,
		`echo \' # c`:  true,
	}
	for line, want := range cases {
		if got := hasTrailingComment(line); got != want {
			t.Errorf("%q: the rule says a comment follows the command = %v, bash says %v", line, got, want)
		}
	}
}

// The line splitter against a planted page: a here-document's body is data
// (bare, quoted, backslash-quoted, hyphenated, glued or "<<-" delimiters), a
// here-string, a shift by a number and a "<<" in a comment are not
// here-documents, a fence in another language and a comment line are not
// command lines, both fence
// markers are read, and a "<<" the splitter misreads is reported, with the
// page's later fences still read.
func TestShellFenceCommandLinesSkipDataAndOtherLanguages(t *testing.T) {
	page := strings.Join([]string{
		"```bash",
		"cat > x.conf <<'EOF'",
		"key = 1   # a comment in the file, not the shell",
		"EOF",
		"grep x <<< \"a # b\"   # this one is a comment",
		"wc -l   # read after a here-string, which is no here-document",
		"# a comment line",
		"```",
		"```python",
		"x = 1  # python",
		"```",
		"~~~sh",
		"ls   # also a comment",
		"~~~",
		"```bash",
		"cat <<EOF",
		"never closed   # data",
		"```",
		"```bash",
		"pwd   # read after the unclosed here-document's fence",
		"```",
		"```bash",
		"cat <<END-OF-DATA",
		"x   # data",
		"END-OF-DATA",
		"date   # read after a hyphenated delimiter",
		"echo $((1<<3)) $(( 1 << 3 ))   # shifts by a number, not here-documents",
		"cat <<\\EOF",
		"y   # data",
		"EOF",
		"id   # read after a backslash-quoted delimiter",
		"cat<<EOF",
		"z   # data, after a glued here-document",
		"EOF",
		"cat <<-EOF",
		"\ttabbed   # data, in a here-document whose tabs are stripped",
		"\tEOF",
		"uname   # read after a <<- here-document",
		"```",
		"```bash",
		"echo $(( 1 << n ))   # a shift by a name, which the splitter misreads",
		"```",
	}, "\n")
	lines, fences, unclosed := shellFenceCommandLines("planted.md", page)
	if fences != 6 {
		t.Errorf("shell fences read = %d, want 6 (five bash and one sh)", fences)
	}
	var flagged, opened []int
	for _, l := range lines {
		if hasTrailingComment(l.text) {
			flagged = append(flagged, l.line)
		}
	}
	for _, l := range unclosed {
		opened = append(opened, l.line)
	}
	if fmt.Sprint(flagged) != "[5 6 13 20 26 27 31 38 41]" {
		t.Errorf("lines with a comment after the command = %v, want [5 6 13 20 26 27 31 38 41] (never a here-document's body or the python fence)", flagged)
	}
	if fmt.Sprint(opened) != "[16 41]" {
		t.Errorf("here-documents that never closed = %v, want [16 41] (the unclosed one, and the shift by a name the splitter misreads)", opened)
	}
	// The ratchet's report over the same page: the nine comments and the two
	// here-documents, line 41 twice (its comment, and the here-document).
	var reported []string
	for _, f := range fenceFindings(lines, unclosed) {
		reported = append(reported, strings.SplitN(f, ": ", 2)[0])
	}
	if want := "[planted.md:5 planted.md:6 planted.md:13 planted.md:20 planted.md:26 planted.md:27 planted.md:31 planted.md:38 planted.md:41 planted.md:16 planted.md:41]"; fmt.Sprint(reported) != want {
		t.Errorf("the ratchet reports %v, want %s", reported, want)
	}
	// A page that ends inside a here-document, with no closing fence.
	if _, _, open := shellFenceCommandLines("eof.md", "```bash\ncat <<EOF\nno close   # data"); len(open) != 1 || open[0].line != 2 {
		t.Errorf("a page ending inside a here-document: unclosed = %v, want the line 2 that opened it", open)
	}
}

// No command line of a shell fence in README.md or docs/ carries a comment
// after the command, and no line opens a here-document the splitter cannot
// see closed (a misread line whose fence's later lines it would not read).
func TestShellFenceCommandsCarryNoTrailingComment(t *testing.T) {
	root, files := docsMarkdownFiles(t)
	var all, unclosed []fenceLine
	fences := 0
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		lines, n, open := shellFenceCommandLines(filepath.ToSlash(must(filepath.Rel(root, f))), string(b))
		all, fences, unclosed = append(all, lines...), fences+n, append(unclosed, open...)
	}
	// The denominator: the fences and command lines read.
	srctest.MinCount(t, "shell fences read", fences, 100)
	srctest.MinCount(t, "command lines read in shell fences", len(all), 600)
	for _, f := range fenceFindings(all, unclosed) {
		t.Error(f)
	}
}

// fenceFindings is what the ratchet reports for the command lines and the
// unclosed here-documents of the shell fences it read: one message per
// line, each beginning "file:line:".
func fenceFindings(lines, unclosed []fenceLine) []string {
	var out []string
	for _, l := range lines {
		if hasTrailingComment(l.text) {
			out = append(out, fmt.Sprintf("%s:%d: a default interactive zsh passes this comment to the command as arguments: %q — put the comment on its own line above the command", l.file, l.line, strings.TrimSpace(l.text)))
		}
	}
	for _, l := range unclosed {
		out = append(out, fmt.Sprintf("%s:%d: this line opens a here-document that does not close before its fence ends, so the rest of the fence was not checked: %q — if it is not a here-document (a shift, a quoted \"<<\"), reword it; if it is, close it inside the fence", l.file, l.line, strings.TrimSpace(l.text)))
	}
	return out
}

// zshUnsafeCommentChars are the characters a comment line of a shell fence
// may not hold. A default interactive zsh reads a "#" line as a command, so
// each of these does something when the line is pasted: a ";" or "&" runs the
// words after it as a command, a "|" pipes into the next word, a "<" or ">"
// reads or writes a file named by the next word, a backquote runs what it
// quotes, an apostrophe opens a quote that may swallow the lines below, and a
// parenthesis is a glob qualifier or a group. A comment line holds none of
// them, and does not end in a backslash, which joins the next line, the
// command below, onto the comment, so that command never runs.
const zshUnsafeCommentChars = "';|<>&`()"

// zshUnsafeCommentChar returns the first character of a comment line that a
// default interactive zsh acts on, a backslash when the line ends in one, or
// "" when there is none.
func zshUnsafeCommentChar(line string) string {
	if j := strings.IndexAny(line, zshUnsafeCommentChars); j >= 0 {
		return line[j : j+1]
	}
	if strings.HasSuffix(strings.TrimRight(line, " \t"), "\\") {
		return "\\"
	}
	return ""
}

// The rule against planted comment lines: one for each character, and lines
// that hold none (double quotes paired, an arrow, a path, a dash).
func TestZshUnsafeCommentCharsArePlanted(t *testing.T) {
	cases := map[string]string{
		"# a; b": ";", "# a | b": "|", "# a > b": ">", "# a < b": "<", "# a & b": "&",
		"# run `x`": "`", "# it's": "'", "# a (b)": "(", "# a b)": ")",
		`# say "hi"`: "", "# a → b, then ~/x/y — c": "", "# --flag=1 and 2.0": "",
		"# continues \\": "\\", "# continues \\  ": "\\", "# a \\ b": "",
	}
	for line, want := range cases {
		if got := zshUnsafeCommentChar(line); got != want {
			t.Errorf("%q: the rule finds %q, want %q", line, got, want)
		}
	}
}

// No comment line of a shell fence in README.md or docs/ holds a character a
// default interactive zsh acts on.
func TestShellFenceCommentLinesHoldNoCharacterZshActsOn(t *testing.T) {
	runs, _ := shellFenceComments(t)
	lines := 0
	for _, r := range runs {
		for i, line := range strings.Split(r.text, "\n") {
			lines++
			if c := zshUnsafeCommentChar(line); c != "" {
				t.Errorf("%s:%d: a default interactive zsh acts on %q in this comment line when it is pasted: %q — reword it without any of %s, and without a backslash at its end", r.file, r.line+i, c, line, zshUnsafeCommentChars)
			}
		}
	}
	// The denominator: the comment lines read.
	srctest.MinCount(t, "comment lines read in shell fences", lines, 300)
}

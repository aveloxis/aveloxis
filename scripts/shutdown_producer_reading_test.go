// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// What the shutdown ratchet reads as a failure log bound to a context:
// planted packages for the two readings that decide whether a log is
// examined at all. One is the context the producing statement names, under
// any name and in any place of the statement. The other is the log call,
// whose message may be any expression.

// plantedShutdownLogs writes a planted package (file name to source) into a
// directory of its own, reads it as the ratchet reads the program, and
// returns one line for every log the audit examined, sorted: its verdict,
// then the message it is known by. A log the audit does not examine has no
// line.
func plantedShutdownLogs(t *testing.T, name string, files map[string]string) []string {
	t.Helper()
	root := t.TempDir()
	for file, src := range files {
		path := filepath.Join(root, "planted", file)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fns, err := readShutdownFuncs(root, "planted")
	if err != nil {
		t.Fatalf("%s: the planted package does not read: %v", name, err)
	}
	verdicts := map[shutdownVerdict]string{
		shutdownClassified:   "classified",
		shutdownOnBackground: "on background",
		shutdownReported:     "reported",
		shutdownUnparsed:     "unparsed",
	}
	var lines []string
	for _, s := range auditSites(fns, func(shutdownFunc) bool { return false }) {
		lines = append(lines, verdicts[s.verdict]+": "+s.msg)
	}
	sort.Strings(lines)
	return lines
}

// shutdownPlanted is one planted package and the lines plantedShutdownLogs
// must return for it.
type shutdownPlanted struct {
	name string
	src  string
	want []string
}

func runShutdownPlanted(t *testing.T, cases []shutdownPlanted) {
	t.Helper()
	for _, tc := range cases {
		got := plantedShutdownLogs(t, tc.name, map[string]string{"a.go": "package main\n" + tc.src})
		if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
			t.Errorf("%s:\n  examined %q\n  want     %q", tc.name, got, tc.want)
		}
	}
}

// A context is read under any name that holds `ctx`, in any case. The
// planted context is a field, which nothing in the body declares, so only
// its name can say what it is.
func TestShutdownProducerReadsContextNamesInAnyCase(t *testing.T) {
	var cases []shutdownPlanted
	for _, name := range []string{"ctx", "runCtx", "relCtx", "cleanupCtx", "hbCtx", "ackCtx", "shutdownCtx", "useCtx", "completionCtx", "gctx", "baseCTX", "Ctx"} {
		cases = append(cases, shutdownPlanted{"a field named " + name, fmt.Sprintf(`
func (s *server) run() {
	if err := s.store.Ping(s.%s); err != nil {
		s.logger.Warn("ping failed", "error", err)
	}
}
`, name), []string{"reported: ping failed"}})
	}
	cases = append(cases,
		// A name that merely holds the letters is read as a context: the
		// audit has no types, and the safe mistake is to examine the log.
		shutdownPlanted{"a field whose name merely holds the letters", `
func (s *server) run() {
	if err := s.store.Ping(s.Octx); err != nil {
		s.logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		shutdownPlanted{"a method whose name merely holds the letters, in upper case", `
func (s *server) run(id int64) {
	if err := s.store.PingWithCtx(id); err != nil {
		s.logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		// The first line of the statement is still searched as text, as it
		// always was, so the letters in a string on it bind the statement.
		shutdownPlanted{"the letters in a string on the statement's first line, as before", `
func (s *server) run(id int64) {
	if err := s.store.Tag(id, "ctx"); err != nil {
		s.logger.Warn("tag failed", "error", err)
	}
}
`, []string{"reported: tag failed"}},
		shutdownPlanted{"a context named on the first line after the statement, as before", `
func run(ctx context.Context, logger *slog.Logger, text string) {
	if err := parse(text); err != nil && ctx.Err() == nil {
		logger.Warn("parse failed", "error", err)
	}
}
`, []string{"classified: parse failed"}},
		// Nothing else in a string is a name.
		shutdownPlanted{"the letters in upper case in a string name nothing", `
func (s *server) run(id int64) {
	if err := s.store.Tag(id, "relCtx"); err != nil {
		s.logger.Warn("tag failed", "error", err)
	}
}
`, nil},
		shutdownPlanted{"the letters in a string on a later line name nothing", `
func (s *server) run(id int64) {
	err := s.store.Tag(id,
		"ctx")
	if err != nil {
		s.logger.Warn("tag failed", "error", err)
	}
}
`, nil},
		shutdownPlanted{"a statement that names no context", `
func (s *server) run(text string) {
	if err := parse(text); err != nil {
		s.logger.Warn("parse failed", "error", err)
	}
}
`, nil},
		// A classification is read on the error, or on a context spelled
		// ctx: one on the producer's own context is not, because a context
		// with a deadline would hide its timeout that way.
		shutdownPlanted{"a context of another name, classified on the error", `
func (s *server) beat(ctx context.Context) {
	hbCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := s.store.Heartbeat(hbCtx); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		s.logger.Warn("heartbeat failed", "error", err)
	}
}
`, []string{"classified: heartbeat failed"}},
		shutdownPlanted{"a context of another name, classified on that context (decided: not read)", `
func (s *server) beat(ctx context.Context) {
	hbCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := s.store.Heartbeat(hbCtx); err != nil {
		if hbCtx.Err() != nil {
			return
		}
		s.logger.Warn("heartbeat failed", "error", err)
	}
}
`, []string{"reported: heartbeat failed"}},
		shutdownPlanted{"a context whose name ends in ctx, classified on that context (not read: it would hide the timeout)", `
func (s *server) run(ctx context.Context) {
	tctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := s.store.Ping(tctx); err != nil {
		if tctx.Err() != nil {
			return
		}
		s.logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		shutdownPlanted{"a field spelled ctx, classified on it", `
func (s *server) run() {
	if err := s.store.Ping(s.ctx); err != nil {
		if s.ctx.Err() != nil {
			return
		}
		s.logger.Warn("ping failed", "error", err)
	}
}
`, []string{"classified: ping failed"}},
		shutdownPlanted{"a context of another name over context.Background(), its cancel deferred", `
func (s *server) release(job *Job) {
	relCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.store.Release(relCtx, job); err != nil {
		s.logger.Warn("release failed", "error", err)
	}
}
`, []string{"on background: release failed"}},
		shutdownPlanted{"the same, its cancel called after the log (decided: refused)", `
func (s *server) release(job *Job) {
	relCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := s.store.Release(relCtx, job); err != nil {
		s.logger.Warn("release failed", "error", err)
	}
	cancel()
}
`, []string{"reported: release failed"}},
	)
	runShutdownPlanted(t, cases)
}

// A context under a name without the letters is read when the body declares
// it as one: by its type, or by what its declaration gives it.
func TestShutdownProducerReadsDeclaredContexts(t *testing.T) {
	runShutdownPlanted(t, []shutdownPlanted{
		{"a parameter of type context.Context", `
func run(parent context.Context, logger *slog.Logger, store *Store) {
	if err := store.Ping(parent); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a parameter of another type", `
func run(parent *Tree, logger *slog.Logger, store *Store) {
	if err := store.Ping(parent); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, nil},
		{"a parameter of type context.Context beside a parameter named context", `
func run(context factory, parent context.Context, logger *slog.Logger, store *Store) {
	if err := store.Ping(parent); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a parameter of another type of the context package", `
func run(halt context.CancelFunc, logger *slog.Logger, store *Store) {
	if err := store.Wait(halt); err != nil {
		logger.Warn("wait failed", "error", err)
	}
}
`, nil},
		{"a parameter of a type named Context in another package", `
func run(parent echo.Context, logger *slog.Logger, store *Store) {
	if err := store.Ping(parent); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, nil},
		{"a parameter of a function literal, of type context.Context", `
func run(logger *slog.Logger, store *Store) {
	walk(func(inner context.Context, id int64) {
		if err := store.Touch(inner, id); err != nil {
			logger.Warn("touch failed", "error", err)
		}
	})
}
`, []string{"reported: touch failed"}},
		{"a variable declared with the type", `
func run(r *http.Request, logger *slog.Logger, store *Store) {
	var base context.Context
	base = r.Context()
	if err := store.Ping(base); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a variable declared from context.WithoutCancel", `
func run(ctx context.Context, logger *slog.Logger, store *Store, ids []int64) {
	detached := context.WithoutCancel(ctx)
	if err := store.Stamp(detached, ids); err != nil {
		logger.Warn("stamp failed", "error", err)
	}
}
`, []string{"on background: stamp failed"}},
		{"a variable declared from context.Background()", `
func run(logger *slog.Logger, store *Store) {
	bg := context.Background()
	if err := store.Ping(bg); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"on background: ping failed"}},
		{"a variable declared with var from context.Background()", `
func run(logger *slog.Logger, store *Store) {
	var bg = context.Background()
	if err := store.Ping(bg); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"on background: ping failed"}},
		{"the first result of signal.NotifyContext", `
func run(logger *slog.Logger, store *Store) {
	sig, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := store.Ping(sig); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"the first result of context.WithTimeout", `
func run(logger *slog.Logger, store *Store) {
	bounded, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := store.Ping(bounded); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"on background: ping failed"}},
		{"the second result of context.WithCancel is its cancel function, not a context", `
func run(parent *Tree, logger *slog.Logger, store *Store) {
	_, halt := context.WithCancel(parent.root)
	if err := store.Wait(halt); err != nil {
		logger.Warn("wait failed", "error", err)
	}
}
`, nil},
		{"the second of two values declared together", `
func run(logger *slog.Logger, store *Store) {
	until, bg := time.Now().Add(time.Hour), context.Background()
	if err := store.PingUntil(bg, until); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"on background: ping failed"}},
		{"the first of two values declared together, the second the context", `
func run(logger *slog.Logger, store *Store) {
	until, bg := time.Now().Add(time.Hour), context.Background()
	if err := store.Until(until); err != nil {
		logger.Warn("until failed", "error", err, "bg", bg)
	}
}
`, nil},
		{"a variable declared from a request's Context method", `
func run(r *http.Request, logger *slog.Logger, store *Store) {
	base := r.Context()
	if err := store.Ping(base); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a variable declared from a method named Context that takes an argument (decided: read)", `
func run(tree *Tree, logger *slog.Logger, store *Store) {
	base := tree.Context(3)
	if err := store.Ping(base); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a variable declared from a field named Context that is not called", `
func run(r *Record, logger *slog.Logger, store *Store) {
	note := r.Context
	if err := store.Note(note); err != nil {
		logger.Warn("note failed", "error", err)
	}
}
`, nil},
		{"a variable declared from another context", `
func run(parent context.Context, logger *slog.Logger, store *Store) {
	inner := parent
	deeper := inner
	if err := store.Ping(deeper); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a variable declared from a package-level context, known by its name", `
func run(logger *slog.Logger, store *Store) {
	base := rootCtx
	if err := store.Ping(base); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a variable declared from a package-level variable of another name", `
func run(logger *slog.Logger, store *Store) {
	base := rootTree
	if err := store.Ping(base); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, nil},
		{"a variable declared from a field whose name holds the letters", `
func (s *server) run() {
	base := s.runCtx
	if err := s.store.Ping(base); err != nil {
		s.logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a variable declared from a field whose name does not", `
func (s *server) run() {
	base := s.root
	if err := s.store.Ping(base); err != nil {
		s.logger.Warn("ping failed", "error", err)
	}
}
`, nil},
		{"a variable declared empty and filled later (a known limit: not read)", `
func (s *server) run() {
	var base *Tree
	base = s.runCtx
	if err := s.store.Ping(base); err != nil {
		s.logger.Warn("ping failed", "error", err)
	}
}
`, nil},
		{"a variable declared from a call that makes no context", `
func run(tree *Tree, logger *slog.Logger, store *Store) {
	base := tree.Root()
	if err := store.Ping(base); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, nil},
		{"a variable declared from another call under another name (a known limit: not read)", `
func (s *server) run() {
	base := s.baseContext()
	if err := s.store.Ping(base); err != nil {
		s.logger.Warn("ping failed", "error", err)
	}
}
`, nil},
		{"a variable named context is not the package", `
func run(context factory, logger *slog.Logger, store *Store) {
	made := context.WithValue(nil, 1, 2)
	if err := store.Ping(made); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, nil},
		{"context.Cause answers an error, not a context", `
func run(done *Tree, logger *slog.Logger) {
	why := context.Cause(done.root)
	if err := check(why); err != nil {
		logger.Warn("check failed", "error", err)
	}
}
`, nil},
	})
}

// A context made in the producing statement itself binds it.
func TestShutdownProducerReadsContextsMadeInTheStatement(t *testing.T) {
	runShutdownPlanted(t, []shutdownPlanted{
		{"context.Background() handed to the call", `
func run(logger *slog.Logger, store *Store) {
	if err := store.Ping(context.Background()); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"on background: ping failed"}},
		{"context.TODO() handed to the call", `
func run(logger *slog.Logger, store *Store) {
	if err := store.Ping(context.TODO()); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`, []string{"reported: ping failed"}},
		{"a request's context handed to the call", `
func run(r *http.Request, logger *slog.Logger, store *Store, id int64) {
	if err := store.Get(r.Context(), id); err != nil {
		logger.Warn("get failed", "error", err)
	}
}
`, []string{"reported: get failed"}},
		{"a request's context, the request's end classified", `
func run(r *http.Request, logger *slog.Logger, store *Store, id int64) {
	if err := store.Get(r.Context(), id); err != nil && !httpserver.RequestEnded(r.Context(), err) {
		logger.Warn("get failed", "error", err)
	}
}
`, []string{"classified: get failed"}},
		{"a method value named Context handed to the call", `
func run(r *http.Request, logger *slog.Logger, store *Store) {
	if err := store.Each(r.Context); err != nil {
		logger.Warn("each failed", "error", err)
	}
}
`, []string{"reported: each failed"}},
		{"a field named Context that is not called", `
func run(r *Record, logger *slog.Logger, store *Store) {
	if err := store.Note(r.Context, r.ID); err != nil {
		logger.Warn("note failed", "error", err)
	}
}
`, []string{"reported: note failed"}},
		{"a field named Context that is read and not handed to a call", `
func run(r *Record, logger *slog.Logger, store *Store) {
	if err := store.Note(r.Context + "!"); err != nil {
		logger.Warn("note failed", "error", err)
	}
}
`, nil},
		{"context.WithoutCancel of the function's own context, handed to the call", `
func run(ctx context.Context, logger *slog.Logger, store *Store, ids []int64) {
	if err := store.Stamp(context.WithoutCancel(ctx), ids); err != nil {
		logger.Warn("stamp failed", "error", err)
	}
}
`, []string{"on background: stamp failed"}},
		{"the same, and the function's own context handed in beside it", `
func run(ctx context.Context, logger *slog.Logger, store *Store) {
	if err := store.Copy(context.WithoutCancel(ctx), ctx); err != nil {
		logger.Warn("copy failed", "error", err)
	}
}
`, []string{"reported: copy failed"}},
		{"a call of the context package that makes no context", `
func run(done *Tree, logger *slog.Logger) {
	if err := context.Cause(done.root); err != nil {
		logger.Warn("ended", "error", err)
	}
}
`, nil},
		{"signal.NotifyContext is the only function of its package that makes one", `
func run(ch chan os.Signal, logger *slog.Logger) {
	if err := signal.Wait(ch); err != nil {
		logger.Warn("wait failed", "error", err)
	}
}
`, nil},
	})
}

// The producing statement is read whole, and it is the statement that
// assigns the error: not its first line alone, and not a statement around
// it.
func TestShutdownProducerReadsTheWholeStatement(t *testing.T) {
	runShutdownPlanted(t, []shutdownPlanted{
		{"the context on a later line of the statement", `
func (s *server) run(row Row) {
	err := s.store.Upsert(
		s.runCtx, row)
	if err != nil {
		s.logger.Warn("upsert failed", "error", err)
	}
}
`, []string{"reported: upsert failed"}},
		{"the context on a later line of a declaration", `
func (s *server) run(row Row) {
	var err = s.store.Upsert(
		s.runCtx, row)
	if err != nil {
		s.logger.Warn("upsert failed", "error", err)
	}
}
`, []string{"reported: upsert failed"}},
		{"the error is the second value of a range over an iterator", `
func (s *server) run() {
	for item, err := range s.client.List(s.runCtx) {
		if err != nil {
			s.logger.Warn("list failed", "error", err)
			return
		}
		use(item)
	}
}
`, []string{"reported: list failed"}},
		{"a range is not read by the background rule (decided: refused)", `
func run(logger *slog.Logger, client *Client) {
	bgCtx := context.Background()
	for item, err := range client.List(bgCtx) {
		if err != nil {
			logger.Warn("list failed", "error", err)
			return
		}
		use(item)
	}
}
`, []string{"reported: list failed"}},
		{"a range whose body names a context, and whose iterator takes none", `
func (s *server) run() {
	for item, err := range s.client.Items() {
		if err != nil {
			s.logger.Warn("list failed", "error", err)
			return
		}
		touch(s.runCtx, item)
	}
}
`, nil},
		{"text that looks like the producer, in a string of a statement that names a context", `
func run(ctx context.Context, logger *slog.Logger, err error) {
	note, n := "err = retry",
		count(ctx)
	logger.Warn("failed", "error", err, "note", note, "n", n)
}
`, nil},
		{"the same text with a context after it on its line: read as text, as before", `
func run(ctx context.Context, logger *slog.Logger, err error) {
	note, n := "err = retry", count(ctx)
	logger.Warn("failed", "error", err, "note", note, "n", n)
}
`, []string{"reported: failed"}},
		{"the same text in a declaration that names a context on a later line", `
func run(ctx context.Context, logger *slog.Logger, err error) {
	var note, n = "err = retry",
		count(ctx)
	logger.Warn("failed", "error", err, "note", note, "n", n)
}
`, nil},
		{"the same text in the body of a range over an iterator that takes a context", `
func (s *server) run(err error) {
	for _, item := range s.client.List(s.runCtx) {
		note := "err = retry"
		s.logger.Warn("failed", "error", err, "note", note, "item", item)
	}
}
`, nil},
		{"the statement around the producer names a context, the producer none", `
func run(ctx context.Context, logger *slog.Logger, text string) {
	worker := func() {
		err := parse(text)
		if err != nil {
			logger.Warn("parse failed", "error", err)
		}
		touch(ctx)
	}
	worker()
}
`, nil},
	})
}

// context.WithoutCancel makes a context no stop can end, whatever it is
// given: the background rule reads it as it reads context.Background().
func TestShutdownDetachedContextShapes(t *testing.T) {
	runShutdownPlanted(t, []shutdownPlanted{
		{"a timeout over context.WithoutCancel, its cancel deferred", `
func run(ctx context.Context, logger *slog.Logger, store *Store) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	if err := store.Clear(cleanupCtx); err != nil {
		logger.Warn("clear failed", "error", err)
	}
}
`, []string{"on background: clear failed"}},
		{"the same, its cancel called before the call", `
func run(ctx context.Context, logger *slog.Logger, store *Store) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	cancel()
	if err := store.Clear(cleanupCtx); err != nil {
		logger.Warn("clear failed", "error", err)
	}
}
`, []string{"reported: clear failed"}},
		{"context.WithCancel over context.WithoutCancel", `
func run(ctx context.Context, logger *slog.Logger, store *Store) {
	saveCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	if err := store.Save(saveCtx); err != nil {
		logger.Warn("save failed", "error", err)
	}
}
`, []string{"reported: save failed"}},
		{"both results of context.WithCancel handed to a call", `
func run(ctx context.Context, logger *slog.Logger) {
	if err := serve(context.WithCancel(ctx)); err != nil {
		logger.Warn("serve failed", "error", err)
	}
}
`, []string{"reported: serve failed"}},
		{"context.WithValue over context.WithoutCancel", `
func run(ctx context.Context, logger *slog.Logger, store *Store) {
	taggedCtx := context.WithValue(context.WithoutCancel(ctx), key, 1)
	if err := store.Save(taggedCtx); err != nil {
		logger.Warn("save failed", "error", err)
	}
}
`, []string{"reported: save failed"}},
		{"a detached context that a branch replaces with the function's own", `
func run(ctx context.Context, logger *slog.Logger, store *Store, wait bool) {
	detached := context.WithoutCancel(ctx)
	if wait {
		detached = ctx
	}
	if err := store.Stamp(detached); err != nil {
		logger.Warn("stamp failed", "error", err)
	}
}
`, []string{"reported: stamp failed"}},
		{"WithoutCancel of a variable named context", `
func run(context factory, ctx *Tree, logger *slog.Logger, store *Store) {
	detachedCtx := context.WithoutCancel(ctx)
	if err := store.Stamp(detachedCtx); err != nil {
		logger.Warn("stamp failed", "error", err)
	}
}
`, []string{"reported: stamp failed"}},
		{"WithoutCancel with no argument is not the standard library's", `
func run(logger *slog.Logger, store *Store) {
	detachedCtx := context.WithoutCancel()
	if err := store.Stamp(detachedCtx); err != nil {
		logger.Warn("stamp failed", "error", err)
	}
}
`, []string{"reported: stamp failed"}},
		{"a parameter every caller fills with a detached context", `
func run(ctx context.Context, logger *slog.Logger, store *Store) {
	stamp(context.WithoutCancel(ctx), logger, store)
}

func stamp(detached context.Context, logger *slog.Logger, store *Store) {
	if err := store.Stamp(detached); err != nil {
		logger.Warn("stamp failed", "error", err)
	}
}
`, []string{"on background: stamp failed"}},
		{"a parameter one caller fills with its own context", `
func run(ctx context.Context, logger *slog.Logger, store *Store) {
	stamp(context.WithoutCancel(ctx), logger, store)
	stamp(ctx, logger, store)
}

func stamp(detached context.Context, logger *slog.Logger, store *Store) {
	if err := store.Stamp(detached); err != nil {
		logger.Warn("stamp failed", "error", err)
	}
}
`, []string{"reported: stamp failed"}},
		{"a detached context and the function's own, both handed to the call", `
func run(ctx context.Context, logger *slog.Logger, store *Store) {
	detached := context.WithoutCancel(ctx)
	if err := store.Copy(detached, ctx); err != nil {
		logger.Warn("copy failed", "error", err)
	}
}
`, []string{"reported: copy failed"}},
	})
}

// A log is read whatever its message is: a variable, a constant, a call or
// a built string is known by the source of that expression.
func TestShutdownLogsWithAMessageThatIsNotALiteral(t *testing.T) {
	const head = `
func (s *server) run(ctx context.Context, component string, n int) {
	err := s.store.Ping(ctx)
	if err == nil {
		return
	}
`
	var cases []shutdownPlanted
	for _, tc := range []struct{ name, call, want string }{
		{"a variable", `s.logger.Warn(msg, "error", err)`, "reported: (expression) msg"},
		{"a constant, with attributes before the error", `s.logger.Error(pingFailedMsg, "n", n, "error", err)`, "reported: (expression) pingFailedMsg"},
		{"a call", `s.logger.Warn(failureMessage(err), "component", component, "error", err)`, "reported: (expression) failureMessage(err)"},
		{"a built string", `s.logger.Warn(component+" shutdown", "error", err)`, `reported: (expression) component+" shutdown"`},
		{"a call with commas and brackets in it", `s.logger.Warn(fmt.Sprintf("%s failed (%d of %d)", component, n, len(s.all[1:])), "error", err)`,
			`reported: (expression) fmt.Sprintf("%s failed (%d of %d)", component, n, len(s.all[1:]))`},
		{"a comma in a string and in a rune of the message", `s.logger.Warn(join("a, b", ',', component), "error", err)`, `reported: (expression) join("a, b", ',', component)`},
		{"a comma in a string of the message, outside every bracket", `s.logger.Warn(component+", again", "error", err)`, `reported: (expression) component+", again"`},
		{"a comma in a raw string of the message, outside every bracket", "s.logger.Warn(component+`, again`, \"error\", err)", "reported: (expression) component+`, again`"},
		{"a raw string", "s.logger.Warn(`ping failed`, \"error\", err)", "reported: (expression) `ping failed`"},
		{"a field", `s.logger.Warn(s.failure.msg, "error", err)`, "reported: (expression) s.failure.msg"},
		{"an expression over two lines, its white space folded", "s.logger.Warn(component+\n\t\t\" shutdown\",\n\t\t\"error\", err)", `reported: (expression) component+ " shutdown"`},
		{"a message that begins with a literal is known by that literal, as before", `s.logger.Warn("ping failed for "+component, "error", err)`, "reported: ping failed for "},
		// What is not a failure log to the audit.
		{"the message is the only argument", `s.logger.Warn(msg)`, ""},
		{"the message is the only argument, and a call with an error pair follows", "s.logger.Warn(msg)\n\tnote(component, \"error\", err)", ""},
		{"the message is the only argument, a call, and a call with an error pair follows", "s.logger.Warn(describe(n))\n\tnote(component, \"error\", err)", ""},
		{"no error attribute", `s.logger.Warn(msg, "component", component)`, ""},
		{"the error under another key (a known limit: not read)", `s.logger.Warn(component+" stamps failed", "first_error", err)`, ""},
		{"the attributes in a slice (a known limit: not read)", `s.logger.Warn(msg, attrs...)`, ""},
		{"the error attribute inside a call of the message", `s.logger.Warn(describe("error", err), "component", component)`, ""},
		{"http.Error is the reply to a request, not a log", `http.Error(w, "error", status)`, ""},
		{"a logger held in a field named http", `s.http.Error(msg, "error", err)`, "reported: (expression) msg"},
		{"a logger whose name ends in http", `grpchttp.Error(msg, "error", err)`, "reported: (expression) msg"},
		{"err.Error() takes no argument", `note(err.Error(), "error", err)`, ""},
	} {
		var want []string
		if tc.want != "" {
			want = []string{tc.want}
		}
		cases = append(cases, shutdownPlanted{tc.name, head + "\t" + tc.call + "\n}\n", want})
	}
	cases = append(cases,
		shutdownPlanted{"http.Error, its status from a call on a context", `
func (s *server) run(ctx context.Context, w http.ResponseWriter) {
	status := s.store.Status(ctx)
	http.Error(w, "error", status)
}
`, nil},
		shutdownPlanted{"a variable message behind a classification", `
func (s *server) run(ctx context.Context, msg string) {
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		return
	}
	if err != nil {
		s.logger.Warn(msg, "error", err)
	}
}
`, []string{"classified: (expression) msg"}},
		shutdownPlanted{"a built message on a context no stop can end", `
func serve(logger *slog.Logger, srv *http.Server, component string) {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn(component+" shutdown", "error", err)
	}
}
`, []string{`on background: (expression) component+" shutdown"`}},
		shutdownPlanted{"an error no statement of the body produced", `
func (t *tree) warn(msg, path string, err error) {
	t.logger.Warn(msg, "path", path, "error", err)
}
`, nil},
		shutdownPlanted{"two logs of one function with the same expression share a key", `
func (s *server) run(ctx context.Context, msg string) {
	if err := s.store.Ping(ctx); err != nil {
		s.logger.Warn(msg, "error", err)
	}
	if err := s.store.Pong(ctx); err != nil {
		s.logger.Warn(msg, "error", err)
	}
}
`, []string{"reported: (expression) msg", "reported: (expression) msg"}},
	)
	runShutdownPlanted(t, cases)
}

// A reviewed entry names a log with a message that is not a literal by the
// key the audit gives it, and is held to it like any other: the entry of an
// expression that was rewritten matches nothing.
func TestShutdownReviewedEntryNamesAnExpressionMessage(t *testing.T) {
	fns := []shutdownFunc{{name: "run", file: "a.go", dir: "planted", main: true, recv: "(s *server)", params: "ctx context.Context, component string", body: `{
	if err := s.store.Ping(ctx); err != nil {
		s.logger.Warn(component+" shutdown", "error", err)
	}
}`}}
	sites := auditSites(fns, func(shutdownFunc) bool { return false })
	if len(sites) != 1 || sites[0].msg != `(expression) component+" shutdown"` || sites[0].verdict != shutdownReported {
		t.Fatalf("the planted log reads as %+v; want one reported log known by its expression", sites)
	}
	entry := shutdownReviewedSite{dir: "planted", fn: "run", msg: `(expression) component+" shutdown"`, reason: "planted"}
	if unreviewed, problems := reviewShutdownSites(sites, []shutdownReviewedSite{entry}); len(unreviewed) != 0 || len(problems) != 0 {
		t.Errorf("an entry that names the expression: unreviewed %q, problems %q; want none", unreviewed, problems)
	}
	entry.msg = `(expression) component+" stop"`
	unreviewed, problems := reviewShutdownSites(sites, []shutdownReviewedSite{entry})
	if len(unreviewed) != 1 || len(problems) != 1 || !strings.Contains(problems[0], "matches no log the audit reports") {
		t.Errorf("an entry for an expression that was rewritten: unreviewed %q, problems %q; want the log unreviewed and the entry matching nothing", unreviewed, problems)
	}
}

// The audit names a body it cannot parse when the body holds a failure log
// some statement produced, whatever that statement names: it cannot say the
// log is not bound to a context.
func TestShutdownAuditNamesAnUnparsedBodyWhateverItsProducerNames(t *testing.T) {
	body := "{\n\tbase := s.root()\n\terr := s.store.Ping(base)\n\tlogger.Warn(\"ping failed\", \"error\", err)\n\tif {\n}"
	violations, examined := auditFuncs([]shutdownFunc{{name: "ping", file: "ping.go", body: body}}, nil)
	if examined != 1 || len(violations) != 1 || !strings.HasPrefix(violations[0], "ping.go::ping::(the audit cannot parse this body") {
		t.Errorf("examined %d, violations %q; want the one entry that names the body the audit cannot parse", examined, violations)
	}
	// A body with no failure log is not named.
	if violations, examined := auditFuncs([]shutdownFunc{{name: "ping", file: "ping.go", body: "{\n\tif {\n}"}}, nil); examined != 0 || len(violations) != 0 {
		t.Errorf("a body with no failure log: examined %d, violations %q; want none", examined, violations)
	}
}

// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestShutdownWidenedSpellingShapes drives the three spellings the audit
// reads since it covers the whole program: `ctx.Err() == nil`,
// `errors.Is(ctx.Err(), context.Canceled)` and `httpserver.RequestEnded(…)`.
// Each body has one failure log; the verdict is whether a cancellation can
// reach it.
func TestShutdownWidenedSpellingShapes(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		unreachable bool
	}{
		// `ctx.Err() == nil` holds when the context is NOT cancelled: it
		// guards a log in its own arm, and nothing else.
		{"the log in the arm of ctx.Err() == nil", `
	err := s.store.Ping(ctx)
	if err != nil {
		if ctx.Err() == nil {
			logger.Warn("ping failed", "error", err)
		}
	}
`, true},
		{"ctx.Err() == nil joined by &&", `
	err := s.store.Ping(ctx)
	if err != nil && ctx.Err() == nil {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"ctx.Err() == nil joined by && to a further test", `
	err := s.store.Ping(ctx)
	if ctx.Err() == nil && s.claim != claimFailed {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"ctx.Err() == nil as a case clause", `
	err := s.store.Ping(ctx)
	switch {
	case err != nil && ctx.Err() == nil:
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"ctx.Err() == nil joined by ||: the arm runs on a cancellation when the other test holds", `
	err := s.store.Ping(ctx)
	if verbose || ctx.Err() == nil {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"the log after the arm of ctx.Err() == nil", `
	err := s.store.Ping(ctx)
	if ctx.Err() == nil {
		failures++
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"the log in the else arm of ctx.Err() == nil: the arm a cancellation runs", `
	err := s.store.Ping(ctx)
	if ctx.Err() == nil {
		failures++
	} else {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"an arm that returns while the context is alive: the log is what a cancellation reaches", `
	err := s.store.Ping(ctx)
	if ctx.Err() == nil {
		return err
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"a ! on the group of ctx.Err() == nil is not read", `
	err := s.store.Ping(ctx)
	if !(ctx.Err() == nil) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"ctx.Err() == nil held in a variable", `
	err := s.store.Ping(ctx)
	alive := ctx.Err() == nil
	if alive {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"ctx.Err() == nil as a case of a switch with a tag", `
	err := s.store.Ping(ctx)
	switch true {
	case ctx.Err() == nil:
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"nil == ctx.Err() is not a spelling the audit reads", `
	err := s.store.Ping(ctx)
	if nil == ctx.Err() {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"a context of another name is not read: a step's own timeout would hide", `
	err := s.store.Ping(ctx)
	if stepCtx.Err() == nil {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"another context's Err() != nil is not read either", `
	err := s.store.Ping(ctx)
	if stepCtx.Err() != nil {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},

		// `errors.Is(ctx.Err(), context.Canceled)`.
		{"errors.Is(ctx.Err(), context.Canceled), the arm returns", `
	err := s.store.Ping(ctx)
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"!errors.Is(ctx.Err(), context.Canceled) with the log in its arm", `
	if err := s.meter.Flush(ctx); err != nil && !errors.Is(ctx.Err(), context.Canceled) {
		logger.Warn("flush failed", "error", err)
	}
`, true},
		{"!errors.Is(ctx.Err(), context.Canceled) joined by ||", `
	err := s.store.Ping(ctx)
	if verbose || !errors.Is(ctx.Err(), context.Canceled) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"errors.Is(ctx.Err(), context.Canceled) with an arm that goes on", `
	err := s.store.Ping(ctx)
	if errors.Is(ctx.Err(), context.Canceled) {
		logger.Debug("stopping")
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"the context's deadline is not its cancellation", `
	err := s.store.Ping(ctx)
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"one call in the first argument is read", `
	err := s.store.Ping(ctx)
	if errors.Is(errors.Unwrap(err), context.Canceled) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"a call two deep in the first argument is not read", `
	err := s.store.Ping(ctx)
	if errors.Is(first(errors.Unwrap(err)), context.Canceled) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},

		// `httpserver.RequestEnded(ctx, err)`: the request path's one function.
		{"httpserver.RequestEnded, the arm returns", `
	err := s.store.Ping(ctx)
	if httpserver.RequestEnded(ctx, err) {
		return
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"httpserver.RequestEnded on the request's own context", `
	rows, err := s.store.List(ctx, r.URL.Query())
	if httpserver.RequestEnded(r.Context(), err) {
		return
	}
	logger.Error("list failed", "rows", len(rows), "error", err)
`, true},
		{"!httpserver.RequestEnded with the log in its arm", `
	err := s.store.Ping(ctx)
	if err != nil && !httpserver.RequestEnded(ctx, err) {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"httpserver.RequestEnded with an arm that goes on to the log", `
	err := s.store.Ping(ctx)
	if httpserver.RequestEnded(ctx, err) {
		level = slog.LevelDebug
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"httpserver.RequestEnded passed to a call", `
	err := s.store.Ping(ctx)
	note(httpserver.RequestEnded(ctx, err))
	logger.Warn("ping failed", "error", err)
`, false},
		{"a function of that name without the package is another function", `
	err := s.store.Ping(ctx)
	if RequestEnded(ctx, err) {
		return
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"!httpserver.RequestEnded joined by ||", `
	err := s.store.Ping(ctx)
	if verbose || !httpserver.RequestEnded(ctx, err) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
	}
	for _, tc := range cases {
		if got := shutdownFixtureVerdict(t, tc.name, tc.body); got != tc.unreachable {
			t.Errorf("%s: unreachable on cancel = %v; want %v", tc.name, got, tc.unreachable)
		}
	}
}

// plantedShutdownVerdict writes a planted package (file name to source) into
// a directory of its own, reads it as the ratchet reads the program, and
// returns the audit's verdict on its one failure log.
func plantedShutdownVerdict(t *testing.T, name string, files map[string]string) shutdownVerdict {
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
	sites := auditSites(fns, func(shutdownFunc) bool { return false })
	if len(sites) != 1 {
		t.Fatalf("%s: the planted package has %d ctx-bound failure logs; want one", name, len(sites))
	}
	return sites[0].verdict
}

// TestShutdownBackgroundContextShapes drives the background rule
// (producerOnBackground) through planted packages. Each has one failure log
// with no classification: the verdict is whether the audit reads that no
// stop can end the context of the call that produced its error.
func TestShutdownBackgroundContextShapes(t *testing.T) {
	const onBackground, reported = shutdownOnBackground, shutdownReported
	cases := []struct {
		name  string
		files map[string]string
		want  shutdownVerdict
	}{
		{"the function's own context.Background()", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, onBackground},
		{"a signal context", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"context.Background() that a branch replaces with a signal context", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store, interruptible bool) {
	ctx := context.Background()
	if interruptible {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(ctx, os.Interrupt)
		defer stop()
	}
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"a timeout over context.Background(), its cancel deferred", map[string]string{"a.go": `package api

func (p *policy) refresh() {
	ctx, cancel := context.WithTimeout(context.Background(), ttl)
	defer cancel()
	snap, err := p.store.Quotas(ctx)
	if err != nil {
		p.logger.Warn("quotas unread", "error", err, "snap", snap)
	}
}
`}, onBackground},
		{"a deadline over context.Background(), its cancel dropped", map[string]string{"a.go": `package api

func (p *policy) refresh() {
	ctx, _ := context.WithDeadline(context.Background(), until)
	snap, err := p.store.Quotas(ctx)
	if err != nil {
		p.logger.Warn("quotas unread", "error", err, "snap", snap)
	}
}
`}, onBackground},
		{"a timeout whose cancel another goroutine calls", map[string]string{"a.go": `package api

func (p *policy) refresh(stop <-chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), ttl)
	defer cancel()
	go func() {
		<-stop
		cancel()
	}()
	snap, err := p.store.Quotas(ctx)
	if err != nil {
		p.logger.Warn("quotas unread", "error", err, "snap", snap)
	}
}
`}, reported},
		{"a timeout whose cancel is handed on", map[string]string{"a.go": `package api

func (p *policy) refresh() {
	ctx, cancel := context.WithTimeout(context.Background(), ttl)
	p.onStop(cancel)
	snap, err := p.store.Quotas(ctx)
	if err != nil {
		p.logger.Warn("quotas unread", "error", err, "snap", snap)
	}
}
`}, reported},
		{"a timeout put over the function's own context.Background() by assignment", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store, budget time.Duration) {
	ctx := context.Background()
	if budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, onBackground},
		{"a timeout over a signal context", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(sigCtx, time.Minute)
	defer cancel()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"context.WithCancel is not read, whatever calls its cancel", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"context.TODO() is not read", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.TODO()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"the package under another name is not read", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := stdcontext.Background()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"a variable named context is not the package", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store, context factory) {
	ctx := context.Background()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"a command's context from cobra", map[string]string{"a.go": `package main

func run(cmd *cobra.Command, logger *slog.Logger, store *Store) {
	ctx := cmd.Context()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"a second context made in the statement", map[string]string{"a.go": `package main

func run(r *http.Request, logger *slog.Logger, store *Store) {
	ctx := context.Background()
	if err := store.Copy(ctx, r.Context()); err != nil {
		logger.Warn("copy failed", "error", err)
	}
}
`}, reported},
		{"two contexts named in the statement, one a signal context", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	if err := store.Copy(ctx, sigCtx); err != nil {
		logger.Warn("copy failed", "error", err)
	}
}
`}, reported},
		{"a context held in a field", map[string]string{"a.go": `package main

func (s *server) run() {
	if err := s.store.Ping(s.ctx); err != nil {
		s.logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"a function literal's own context parameter", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	walk(ctx, func(ctx context.Context, id int64) {
		if err := store.Touch(ctx, id); err != nil {
			logger.Warn("touch failed", "error", err)
		}
	})
}
`}, reported},
		{"a function literal's context parameter in a function whose own is context.Background()", map[string]string{"a.go": `package main

func start(logger *slog.Logger, store *Store) {
	run(context.Background(), logger, store)
}

func run(ctx context.Context, logger *slog.Logger, store *Store) {
	sig, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	walk(sig, func(ctx context.Context, id int64) {
		if err := store.Touch(ctx, id); err != nil {
			logger.Warn("touch failed", "error", err)
		}
	})
}
`}, reported},
		{"the second of two values assigned together", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	until, ctx := time.Now().Add(time.Hour), context.Background()
	if err := store.PingUntil(ctx, until); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, onBackground},
		{"the first of two values assigned together, the second context.Background()", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store, sig context.Context) {
	ctx, spare := sig, context.Background()
	if err := store.Copy(ctx, spare); err != nil {
		logger.Warn("copy failed", "error", err)
	}
}
`}, reported},
		{"a context whose address is taken", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	rebind(&ctx)
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},

		// A parameter is read through every call of the function.
		{"a parameter its one caller fills with context.Background()", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	addOne(ctx, store, logger)
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, onBackground},
		{"a parameter filled through two functions, in two files", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	page(ctx, store, logger)
}
`, "b.go": `package main

func page(ctx context.Context, store *Store, logger *slog.Logger) {
	section(logger, ctx, store)
}

func section(logger *slog.Logger, ctx context.Context, store *Store) {
	if err := store.Top(ctx); err != nil {
		logger.Warn("section omitted", "error", err)
	}
}
`}, onBackground},
		{"a parameter one of two callers fills with a signal context", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	addOne(ctx, store, logger)
}

func serve(logger *slog.Logger, store *Store) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	addOne(ctx, store, logger)
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"a parameter the body fills again", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	addOne(context.Background(), store, logger)
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	ctx = store.Scope(ctx)
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"a function that is never called", map[string]string{"a.go": `package main

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"a function used as a value", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	addOne(context.Background(), store, logger)
	each(store, addOne)
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"a function called with its arguments spread", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store, rest []any) {
	addOne(rest...)
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"an exported function of a package other packages import", map[string]string{"a.go": `package store

func run(logger *slog.Logger, store *Store) {
	AddOne(context.Background(), store, logger)
}

func AddOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"an exported function of a command: nothing imports it", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	AddOne(context.Background(), store, logger)
}

func AddOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, onBackground},
		{"a function that calls itself", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	walk(context.Background(), store, logger, 3)
}

func walk(ctx context.Context, store *Store, logger *slog.Logger, depth int) {
	if err := store.Visit(ctx, depth); err != nil {
		logger.Warn("visit failed", "error", err)
	}
	if depth > 0 {
		walk(ctx, store, logger, depth-1)
	}
}
`}, onBackground},
		{"a function started as a goroutine", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	go addOne(ctx, store, logger)
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, onBackground},
		{"a local variable of the function's name elsewhere is not a use of it", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	addOne(context.Background(), store, logger)
}

func count(rows []int) int {
	addOne := 0
	for range rows {
		addOne++
	}
	return addOne
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, onBackground},

		{"a method of another type with the function's name is not a call of the function", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	addOne(context.Background(), store, logger)
}

func (q *queue) drain(r *http.Request) {
	q.addOne(r.Context())
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, onBackground},
		{"the function's name as a field's key is a use the rule does not read", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	addOne(context.Background(), store, logger)
	register(hooks{addOne: true})
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"a statement that spells ctx only in a string names no context", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store, parent context.Context) {
	if err := store.Tag(parent, "ctx"); err != nil {
		logger.Warn("tag failed", "error", err)
	}
}
`}, reported},
		{"a context that is declared and never filled", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	var ctx context.Context
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"a context declared, then filled with context.Background()", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	var ctx context.Context
	ctx = context.Background()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, onBackground},
		{"a context declared with context.Background() as its value", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	var ctx = context.Background()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, onBackground},
		{"a receiver named context is not the package", map[string]string{"a.go": `package main

func (context *factory) run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"the variable of a range is not read", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store, all []context.Context) {
	for _, ctx := range all {
		if err := store.Ping(ctx); err != nil {
			logger.Warn("ping failed", "error", err)
		}
	}
}
`}, reported},

		{"a context a range assigns", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store, all []context.Context) {
	ctx := context.Background()
	for _, ctx = range all {
		if err := store.Ping(ctx); err != nil {
			logger.Warn("ping failed", "error", err)
		}
	}
}
`}, reported},
		{"the second name of one parameter field", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	sig, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	both(sig, context.Background(), store, logger)
}

func both(parent, ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, onBackground},
		{"the first name of one parameter field, the second filled with a signal context", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	sig, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	both(context.Background(), sig, store, logger)
}

func both(parent, ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"a parameter after a field of two names", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	sig, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	named(sig, sig, context.Background(), store, logger)
}

func named(first, second any, ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, onBackground},

		// A package-level variable is read as a function of its own.
		{"a function a package-level variable holds is used as a value", map[string]string{"a.go": `package main

var hooks = []func(context.Context, *Store, *slog.Logger){addOne}

func run(logger *slog.Logger, store *Store) {
	addOne(context.Background(), store, logger)
}

func addOne(ctx context.Context, store *Store, logger *slog.Logger) {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}
`}, reported},
		{"a log in the function literal of a package-level variable, on a signal context", map[string]string{"a.go": `package main

var pingCmd = &cobra.Command{
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		if err := store.Ping(ctx); err != nil {
			logger.Warn("ping failed", "error", err)
		}
		return nil
	},
}
`}, reported},
		{"a log in the function literal of a package-level variable, on context.Background()", map[string]string{"a.go": `package main

var (
	pingEvery = time.Minute
	pingCmd   = &cobra.Command{
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			if err := store.Ping(ctx); err != nil {
				logger.Warn("ping failed", "error", err)
			}
			return nil
		},
	}
)
`}, onBackground},
		{"a context held in a package-level variable is not read", map[string]string{"a.go": `package main

var basectx = context.Background()

func run(logger *slog.Logger, store *Store) {
	if err := store.Ping(basectx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}
`}, reported},
		{"a function a package-level variable calls with a context of its own", map[string]string{"a.go": `package main

var basectx, stopBase = signal.NotifyContext(context.Background(), os.Interrupt)

var started = addOne(basectx, defaultStore, defaultLogger)

func addOne(ctx context.Context, store *Store, logger *slog.Logger) bool {
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
	return true
}
`}, reported},

		// A method is matched to its calls by name.
		{"a method its one caller gives context.Background()", map[string]string{"a.go": `package scheduler

func (s *Scheduler) stop() {
	s.releaseParked(context.Background())
}

func (s *Scheduler) releaseParked(ctx context.Context) {
	n, err := s.store.Release(ctx, s.workerID)
	if err != nil {
		s.logger.Warn("release failed", "error", err, "n", n)
	}
}
`}, onBackground},
		{"a method one caller gives the worker's context", map[string]string{"a.go": `package scheduler

func (s *Scheduler) stop() {
	s.releaseParked(context.Background())
}

func (s *Scheduler) tick(ctx context.Context) {
	s.releaseParked(ctx)
}

func (s *Scheduler) run() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	s.tick(ctx)
}

func (s *Scheduler) releaseParked(ctx context.Context) {
	n, err := s.store.Release(ctx, s.workerID)
	if err != nil {
		s.logger.Warn("release failed", "error", err, "n", n)
	}
}
`}, reported},
		{"a method of the same name on another type, called with a request's context: refused by name", map[string]string{"a.go": `package scheduler

func (s *Scheduler) stop() {
	s.releaseParked(context.Background())
}

func (h *handler) serve(r *http.Request) {
	h.pool.releaseParked(r.Context())
}

func (s *Scheduler) releaseParked(ctx context.Context) {
	n, err := s.store.Release(ctx, s.workerID)
	if err != nil {
		s.logger.Warn("release failed", "error", err, "n", n)
	}
}
`}, reported},
		{"a function of the method's name is not a call of the method", map[string]string{"a.go": `package scheduler

func (s *Scheduler) stop() {
	s.releaseParked(context.Background())
}

func (s *Scheduler) tick() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	releaseParked(ctx, s.workerID)
}

func releaseParked(ctx context.Context, worker string) {}

func (s *Scheduler) releaseParked(ctx context.Context) {
	n, err := s.store.Release(ctx, s.workerID)
	if err != nil {
		s.logger.Warn("release failed", "error", err, "n", n)
	}
}
`}, onBackground},
		{"a method taken as a value", map[string]string{"a.go": `package scheduler

func (s *Scheduler) stop() {
	s.releaseParked(context.Background())
	s.atExit = s.releaseParked
}

func (s *Scheduler) releaseParked(ctx context.Context) {
	n, err := s.store.Release(ctx, s.workerID)
	if err != nil {
		s.logger.Warn("release failed", "error", err, "n", n)
	}
}
`}, reported},
	}
	for _, tc := range cases {
		if got := plantedShutdownVerdict(t, tc.name, tc.files); got != tc.want {
			t.Errorf("%s: verdict %d; want %d (1 is on a background context, 2 is reported)", tc.name, got, tc.want)
		}
	}
}

// A tree the reader cannot read whole is an error, never a tree with fewer
// functions: a file that does not parse, and a directory it may not open.
func TestShutdownReaderFailsOnWhatItCannotRead(t *testing.T) {
	root := t.TempDir()
	good := filepath.Join(root, "planted", "good")
	if err := os.MkdirAll(good, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(good, "a.go"), []byte("package good\n\nfunc run() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	fns, err := readShutdownFuncs(root, "planted")
	if err != nil || len(fns) != 1 || fns[0].dir != "planted/good" || fns[0].name != "run" || fns[0].main {
		t.Fatalf("a tree of one function read as %+v, error %v", fns, err)
	}
	if err := os.WriteFile(filepath.Join(good, "b.go"), []byte("package good\n\nfunc broken( {\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if fns, err := readShutdownFuncs(root, "planted"); err == nil {
		t.Errorf("a file that does not parse was passed over: %d functions read and no error", len(fns))
	}
	if err := os.WriteFile(filepath.Join(good, "b.go"), []byte("package good\n\nfunc second() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := readShutdownFuncs(root, "missing"); err == nil {
		t.Error("a tree that does not exist read as an empty one")
	}
	if os.Geteuid() == 0 {
		t.Skip("running as root: no directory is closed to root, so the unreadable-directory half cannot be driven")
	}
	closed := filepath.Join(root, "planted", "closed")
	if err := os.MkdirAll(closed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(closed, "c.go"), []byte("package closed\n\nfunc hidden() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(closed, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(closed, 0o755) })
	if fns, err := readShutdownFuncs(root, "planted"); err == nil {
		t.Errorf("a directory the reader may not open was passed over: %d functions read and no error", len(fns))
	}
}

// A function the audit cannot parse may hold a call it cannot see: beside
// one, no parameter is read through its callers.
func TestShutdownBackgroundRuleRefusesBesideAnUnreadableFunction(t *testing.T) {
	addOne := shutdownFunc{name: "addOne", file: "a.go", dir: "planted", main: true,
		params: "ctx context.Context, store *Store, logger *slog.Logger",
		body: `{
	if err := store.Add(ctx); err != nil {
		logger.Error("add failed", "error", err)
	}
}`}
	run := shutdownFunc{name: "run", file: "a.go", dir: "planted", main: true, body: `{
	addOne(context.Background(), store, logger)
}`}
	unreadable := shutdownFunc{name: "other", file: "b.go", dir: "planted", main: true, body: "{\n\tif {\n}"}
	verdict := func(fns ...shutdownFunc) shutdownVerdict {
		t.Helper()
		sites := auditSites(fns, func(shutdownFunc) bool { return false })
		if len(sites) != 1 {
			t.Fatalf("the planted functions have %d ctx-bound failure logs; want one", len(sites))
		}
		return sites[0].verdict
	}
	if got := verdict(run, addOne); got != shutdownOnBackground {
		t.Fatalf("every caller readable: verdict %d; want on a background context (%d)", got, shutdownOnBackground)
	}
	if got := verdict(run, unreadable, addOne); got != shutdownReported {
		t.Errorf("beside a function that does not parse: verdict %d; want reported (%d)", got, shutdownReported)
	}
	// In another package the unreadable function is no caller.
	elsewhere := unreadable
	elsewhere.dir = "planted/elsewhere"
	if got := verdict(run, elsewhere, addOne); got != shutdownOnBackground {
		t.Errorf("an unreadable function of another package: verdict %d; want on a background context (%d)", got, shutdownOnBackground)
	}
}

// A planted package whose log classifies is not judged by the background
// rule at all, and one the rule passes is not reported: the two verdicts
// stay apart in what the audit returns.
func TestShutdownVerdictsStayApart(t *testing.T) {
	classified := plantedShutdownVerdict(t, "classified", map[string]string{"a.go": `package main

func run(logger *slog.Logger, store *Store) {
	ctx := context.Background()
	if err := store.Ping(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		logger.Warn("ping failed", "error", err)
	}
}
`})
	if classified != shutdownClassified {
		t.Errorf("a log behind a classification has verdict %d; want classified (%d)", classified, shutdownClassified)
	}
	violations, examined := auditFuncs([]shutdownFunc{{name: "run", file: "a.go", body: `{
	ctx := context.Background()
	if err := store.Ping(ctx); err != nil {
		logger.Warn("ping failed", "error", err)
	}
}`}}, nil)
	if examined != 1 || len(violations) != 0 {
		t.Errorf("a log on context.Background(): examined %d, reported %q; want one examined and none reported", examined, violations)
	}
}

// The reviewed list is held to the logs the audit reports: an entry without
// its site, with another count of sites, without a reason or listed twice is
// a problem, and a reported log no entry names is unreviewed.
func TestShutdownReviewedListIsHeldToItsSites(t *testing.T) {
	site := func(dir, fn, msg string, verdict shutdownVerdict) shutdownSite {
		return shutdownSite{fn: shutdownFunc{dir: dir, file: "f.go", name: fn}, msg: msg, verdict: verdict}
	}
	sites := []shutdownSite{
		site("cmd/x", "run", "stamp failed", shutdownReported),
		site("cmd/x", "run", "twice failed", shutdownReported),
		site("cmd/x", "run", "twice failed", shutdownReported),
		site("cmd/x", "run", "classified now", shutdownClassified),
		site("cmd/x", "run", "on background now", shutdownOnBackground),
		site("cmd/x", "other", "stamp failed", shutdownReported),
		site("cmd/x", "broken", "(the audit cannot parse this body: x)", shutdownUnparsed),
	}
	entry := func(fn, msg string, n int, reason string) shutdownReviewedSite {
		return shutdownReviewedSite{dir: "cmd/x", fn: fn, msg: msg, sites: n, reason: reason}
	}
	for _, tc := range []struct {
		name       string
		reviewed   []shutdownReviewedSite
		unreviewed []string
		problems   []string // a part of each problem, in order
	}{
		{"nothing reviewed: every reported log is unreviewed, and only those",
			nil,
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			nil},
		{"an entry names its one log, in its function only",
			[]shutdownReviewedSite{entry("run", "stamp failed", 0, "the store detaches")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			nil},
		{"an entry for two logs under one key states the two",
			[]shutdownReviewedSite{entry("run", "twice failed", 2, "both run on the detached context")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::stamp failed"},
			nil},
		{"an entry that states one log where the audit reports two",
			[]shutdownReviewedSite{entry("run", "twice failed", 0, "one of them was read")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::stamp failed"},
			[]string{`"cmd/x|run|twice failed" reviews 1 log(s) and the audit reports 2`}},
		{"an entry that states two logs where the audit reports one",
			[]shutdownReviewedSite{entry("run", "stamp failed", 2, "both run on the detached context")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			[]string{`"cmd/x|run|stamp failed" reviews 2 log(s) and the audit reports 1`}},
		{"an entry whose site was reworded, or is gone",
			[]shutdownReviewedSite{entry("run", "stamp could not be written", 0, "the store detaches")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			[]string{`"cmd/x|run|stamp could not be written" matches no log the audit reports`}},
		{"an entry whose function was renamed",
			[]shutdownReviewedSite{entry("runAll", "stamp failed", 0, "the store detaches")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			[]string{`"cmd/x|runAll|stamp failed" matches no log the audit reports`}},
		{"an entry for a log that classifies now",
			[]shutdownReviewedSite{entry("run", "classified now", 0, "it was unreachable")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			[]string{`"cmd/x|run|classified now" matches no log the audit reports`}},
		{"an entry for a log the background rule passes now",
			[]shutdownReviewedSite{entry("run", "on background now", 0, "it was unreachable")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			[]string{`"cmd/x|run|on background now" matches no log the audit reports`}},
		{"an entry without a reason",
			[]shutdownReviewedSite{entry("run", "stamp failed", 0, "  ")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			[]string{`"cmd/x|run|stamp failed" gives no reason`}},
		{"an entry listed twice",
			[]shutdownReviewedSite{entry("run", "stamp failed", 0, "the store detaches"), entry("run", "stamp failed", 0, "the store detaches")},
			[]string{"cmd/x/f.go::broken::(the audit cannot parse this body: x)", "cmd/x/f.go::other::stamp failed", "cmd/x/f.go::run::twice failed", "cmd/x/f.go::run::twice failed"},
			[]string{`"cmd/x|run|stamp failed" is listed twice`}},
	} {
		unreviewed, problems := reviewShutdownSites(sites, tc.reviewed)
		if strings.Join(unreviewed, "\n") != strings.Join(tc.unreviewed, "\n") {
			t.Errorf("%s: unreviewed\n  %q\nwant\n  %q", tc.name, unreviewed, tc.unreviewed)
		}
		if len(problems) != len(tc.problems) {
			t.Errorf("%s: problems %q; want %d", tc.name, problems, len(tc.problems))
			continue
		}
		for i, want := range tc.problems {
			if !strings.Contains(problems[i], want) {
				t.Errorf("%s: problem %q; want it to say %q", tc.name, problems[i], want)
			}
		}
	}
}

// Every entry of the real list gives its directory, function, message and
// reason, and the real list has no problem with the program as it stands
// (the ratchet fails on one too; here the list is read on its own).
func TestShutdownReviewedEntriesAreComplete(t *testing.T) {
	for _, e := range shutdownReviewed {
		if e.dir == "" || e.fn == "" || e.msg == "" || strings.TrimSpace(e.reason) == "" {
			t.Errorf("reviewed entry %+v lacks its directory, function, message or reason", e)
		}
		if e.sites < 0 {
			t.Errorf("reviewed entry %q states %d sites", srctest.SiteKey(e.dir, e.fn, e.msg), e.sites)
		}
	}
}

// The scan's reach is held area by area: fewer functions read, or fewer logs
// examined, than an area's floor is a problem, and so is a scan with no
// floors at all. A package below an area counts toward it.
func TestShutdownReachIsHeldByArea(t *testing.T) {
	functions := map[string]int{"cmd/aveloxis": 380, "internal/api": 368, "internal/platform": 212, "internal/platform/gitlab": 64, "internal/apiextra": 500}
	examined := map[string]int{"cmd/aveloxis": 74, "internal/api": 11, "internal/platform/gitlab": 3, "internal/apiextra": 90}
	for _, tc := range []struct {
		name     string
		floors   []shutdownFloor
		problems []string
	}{
		{"every area at or above its floor", []shutdownFloor{{"cmd", 380, 74}, {"internal/api", 368, 11}, {"internal/platform", 276, 3}}, nil},
		{"no floors", nil, []string{"has no floors"}},
		{"an area the scan no longer reads", []shutdownFloor{{"internal/scheduler", 150, 100}},
			[]string{"read only 0 functions in internal/scheduler (floor 150)", "examined only 0 ctx-bound failure logs in internal/scheduler (floor 100)"}},
		{"one function short", []shutdownFloor{{"cmd", 381, 0}}, []string{"read only 380 functions in cmd (floor 381)"}},
		{"one log short", []shutdownFloor{{"internal/api", 0, 12}}, []string{"examined only 11 ctx-bound failure logs in internal/api (floor 12)"}},
		{"a directory that only starts with the area's name is not in it", []shutdownFloor{{"internal/api", 369, 12}},
			[]string{"read only 368 functions in internal/api (floor 369)", "examined only 11 ctx-bound failure logs in internal/api (floor 12)"}},
		{"packages below the area count toward it", []shutdownFloor{{"internal/platform", 277, 4}},
			[]string{"read only 276 functions in internal/platform (floor 277)", "examined only 3 ctx-bound failure logs in internal/platform (floor 4)"}},
	} {
		problems := shutdownReachProblems(functions, examined, tc.floors)
		if len(problems) != len(tc.problems) {
			t.Errorf("%s: problems %q; want %d", tc.name, problems, len(tc.problems))
			continue
		}
		for i, want := range tc.problems {
			if !strings.Contains(problems[i], want) {
				t.Errorf("%s: problem %q; want it to say %q", tc.name, problems[i], want)
			}
		}
	}
}

// The ratchet fails on each kind of failure, and on nothing else: a problem
// of the reviewed list or of the scan's reach, a reported log that neither
// the reviewed list nor the baseline names, and a baseline entry that no
// longer violates.
func TestShutdownRatchetFailsOnEachKind(t *testing.T) {
	for _, tc := range []struct {
		name     string
		audit    shutdownAudit
		baseline map[string]bool
		want     []string // a part of each failure, in order
	}{
		{"nothing reported, an empty baseline", shutdownAudit{}, nil, nil},
		{"a problem of the reviewed list", shutdownAudit{problems: []string{"reviewed entry x matches no log"}}, nil,
			[]string{"reviewed entry x matches no log"}},
		{"a reported log nobody reviewed", shutdownAudit{unreviewed: []string{"cmd/x/f.go::run::stamp failed"}}, nil,
			[]string{"NEW unclassified ctx-bound failure log:\n  cmd/x/f.go::run::stamp failed"}},
		{"a reported log the baseline names", shutdownAudit{unreviewed: []string{"cmd/x/f.go::run::stamp failed"}},
			map[string]bool{"cmd/x/f.go::run::stamp failed": true}, nil},
		{"a baseline entry that no longer violates", shutdownAudit{},
			map[string]bool{"cmd/x/f.go::run::stamp failed": true},
			[]string{"baseline entry no longer violates"}},
		{"all three at once", shutdownAudit{problems: []string{"the shutdown scan read only 0 functions"}, unreviewed: []string{"cmd/x/f.go::run::new"}},
			map[string]bool{"cmd/x/f.go::run::old": true},
			[]string{"the shutdown scan read only 0 functions", "cmd/x/f.go::run::new", "cmd/x/f.go::run::old"}},
	} {
		failures := shutdownRatchetFailures(tc.audit, tc.baseline)
		if len(failures) != len(tc.want) {
			t.Errorf("%s: failures %q; want %d", tc.name, failures, len(tc.want))
			continue
		}
		for i, want := range tc.want {
			if !strings.Contains(failures[i], want) {
				t.Errorf("%s: failure %q; want it to say %q", tc.name, failures[i], want)
			}
		}
	}
}

// The scan applies the reviewed list and the floors it is given to the real
// program. With the ratchet's own it has nothing to report. Without the
// reviewed list, the logs the list names are the unreviewed ones, each of
// them: an entry removes its own log and no other. And an entry for a site
// that does not exist, or a floor the program does not reach, is a problem.
func TestShutdownScanAppliesItsListAndFloors(t *testing.T) {
	audit := scanShutdownClassification(t, shutdownReviewed, shutdownFloors)
	if len(audit.unreviewed) != 0 || len(audit.problems) != 0 {
		t.Fatalf("the scan with the ratchet's own list and floors: unreviewed %q, problems %q; want none", audit.unreviewed, audit.problems)
	}

	bare := scanShutdownClassification(t, nil, shutdownFloors)
	var listed []string
	for _, e := range shutdownReviewed {
		for range max(e.sites, 1) {
			listed = append(listed, e.dir+"/"+e.fn+"::"+e.msg)
		}
	}
	var unreviewed []string
	for _, v := range bare.unreviewed {
		// dir/file::func::message, without the file.
		file, rest, _ := strings.Cut(v, "::")
		unreviewed = append(unreviewed, filepath.ToSlash(filepath.Dir(file))+"/"+rest)
	}
	sort.Strings(listed)
	sort.Strings(unreviewed)
	if strings.Join(listed, "\n") != strings.Join(unreviewed, "\n") {
		t.Errorf("without the reviewed list the scan reports\n  %q\nand the list names\n  %q", unreviewed, listed)
	}

	gone := shutdownReviewedSite{dir: "cmd/aveloxis", fn: "runCollect", msg: "a log that was never there", reason: "planted"}
	strict := scanShutdownClassification(t, append([]shutdownReviewedSite{gone}, shutdownReviewed...),
		append([]shutdownFloor{{area: "cmd", functions: 1 << 30}, {area: "internal/scheduler", examined: 1 << 30}}, shutdownFloors...))
	for _, want := range []string{
		`"cmd/aveloxis|runCollect|a log that was never there" matches no log the audit reports`,
		"functions in cmd (floor 1073741824)",
		"ctx-bound failure logs in internal/scheduler (floor 1073741824)",
	} {
		found := false
		for _, problem := range strict.problems {
			found = found || strings.Contains(problem, want)
		}
		if !found {
			t.Errorf("the scan's problems %q do not say %q", strict.problems, want)
		}
	}
	if len(strict.problems) != 3 {
		t.Errorf("the scan with one planted entry and two planted floors has %d problems; want those three: %q", len(strict.problems), strict.problems)
	}
}

// The migration steps the audit leaves out are internal/db's: a function of
// the same name in another package is audited.
func TestShutdownMigrationExclusionStaysInTheStore(t *testing.T) {
	migration := map[string]bool{"RunMigrations": true, "backfill": true}
	for _, tc := range []struct {
		dir, name string
		step      bool
	}{
		{"internal/db", "backfill", true},
		{"internal/db/steps", "backfill", true},
		{"internal/db", "Ping", false},
		{"cmd/aveloxis", "backfill", false},
		{"internal/dbtools", "backfill", false},
		{"internal/collector", "RunMigrations", false},
	} {
		if got := shutdownMigrationStep(shutdownFunc{dir: tc.dir, name: tc.name}, migration); got != tc.step {
			t.Errorf("%s in %s: left out of the audit = %v; want %v", tc.name, tc.dir, got, tc.step)
		}
	}
}

// shutdownTreesNotAudited are the top-level directories that hold Go code
// the ratchet does not audit, each with why none of it runs in the program.
var shutdownTreesNotAudited = map[string]string{
	"scripts": "the standing-rules registry, a generator run by hand, and test data: no part of a running command",
}

// The ratchet audits every tree of the repository that holds the program's
// Go code. A new top-level directory with non-test Go files is a tree the
// audit would not see: it is added to shutdownScanRoots, or named above with
// the reason. And the scan does read the packages the rule was widened to.
func TestShutdownScanReadsTheWholeProgram(t *testing.T) {
	root := srctest.Root(t)
	audited := map[string]bool{}
	for _, tree := range shutdownScanRoots {
		audited[tree] = true
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, e := range entries {
		// As the go tool reads a module: a directory whose name starts with
		// a dot or an underscore holds no package of it, nor does testdata.
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") || strings.HasPrefix(e.Name(), "_") || e.Name() == "testdata" {
			continue
		}
		hasGo := false
		err := filepath.Walk(filepath.Join(root, e.Name()), func(p string, i os.FileInfo, werr error) error {
			if werr != nil {
				return werr
			}
			if i.IsDir() {
				if name := i.Name(); p != filepath.Join(root, e.Name()) && (strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata") {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(p, ".go") && !strings.HasSuffix(p, "_test.go") {
				hasGo = true
				return filepath.SkipAll
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !hasGo {
			continue
		}
		seen++
		_, excused := shutdownTreesNotAudited[e.Name()]
		switch {
		case audited[e.Name()] && excused:
			t.Errorf("%s is audited and also listed as not audited: remove it from shutdownTreesNotAudited", e.Name())
		case !audited[e.Name()] && !excused:
			t.Errorf("%s holds non-test Go files and the shutdown ratchet does not audit it: add it to shutdownScanRoots, or to shutdownTreesNotAudited with the reason none of it runs in the program", e.Name())
		}
	}
	srctest.MinCount(t, "top-level directories with Go code", seen, len(shutdownScanRoots)+len(shutdownTreesNotAudited))
	for tree := range shutdownTreesNotAudited {
		if _, err := os.Stat(filepath.Join(root, tree)); err != nil {
			t.Errorf("shutdownTreesNotAudited names %s, which is not a directory of the repository: remove the entry", tree)
		}
	}

	audit := scanShutdownClassification(t, shutdownReviewed, shutdownFloors)
	for _, dir := range []string{"cmd/aveloxis", "internal/api", "internal/collector", "internal/collector/distribution", "internal/db",
		"internal/platform", "internal/platform/github", "internal/platform/gitlab", "internal/scheduler", "internal/web", "internal/monitor", "internal/admin"} {
		if audit.functions[dir] == 0 {
			t.Errorf("the shutdown scan read no function of %s", dir)
		}
	}
	// Every floor names an area the scan reads: a floor on a directory that
	// was renamed would hold nothing.
	for _, floor := range shutdownFloors {
		if floor.functions <= 0 {
			t.Errorf("the floor of %s holds no functions: every area has a floor on what the scan reads of it", floor.area)
		}
	}
}

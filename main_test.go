package yamux

import (
	"log"
	"log/slog"
	"os"
	"strings"
	"testing"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	baselog "github.com/gostdlib/base/telemetry/log"
)

// The test binary's logging contexts. github.com/gostdlib/base/context has no exported way to put a chosen logger on a
// context: Attach puts log.Default() of github.com/gostdlib/base/telemetry/log there, as it is when Attach runs. So
// TestMain, which runs before every test and alone, swaps that default for each logger it wants, attaches it, and swaps
// it back; a session made with one of these contexts logs to that logger for its whole life (Session.ctx), whatever the
// default is afterwards. This file imports log/slog: building a handler needs its types, and the owner's no-slog rule is
// for non-test code.
var (
	// quietCtx's logger discards. Benchmarks make their sessions with it (sessionCtx), so a teardown log line never lands
	// in the middle of a benchmark result line.
	quietCtx context.Context
	// captureCtx's logger records every message in captured (TestStartLogs).
	captureCtx context.Context
	captured   = &recordHandler{}
	// keepaliveCtx's logger records every message, with its level, in keepaliveLogs (TestKeepaliveClose). It is
	// separate from captureCtx so that test can count every Error line its own sessions log.
	keepaliveCtx  context.Context
	keepaliveLogs = &recordHandler{}
	// defaultSeen is the default logger's handler while the tests run: it forwards everything to the original default
	// and records the messages that TestStartLogs looks for (watchPrefix), so that test can show none of its lines went
	// to the default logger.
	defaultSeen = &recordHandler{watch: watchPrefix}
)

// watchPrefix starts the log line TestStartLogs triggers (handleGoAway's line for an unknown GoAway code).
const watchPrefix = "yamux: received go away with error code: "

func TestMain(m *testing.M) {
	// log.Set also calls slog.SetDefault, which redirects the standard log package: all of it is put back below.
	prevSlog, prevOut, prevFlags := slog.Default(), log.Writer(), log.Flags()
	orig := baselog.Default()

	quietCtx = attachLogger(slog.New(slog.DiscardHandler))
	captureCtx = attachLogger(slog.New(captured))
	keepaliveCtx = attachLogger(slog.New(keepaliveLogs))
	defaultSeen.next = orig.Handler()
	baselog.Set(slog.New(defaultSeen))

	slog.SetDefault(prevSlog)
	log.SetOutput(prevOut)
	log.SetFlags(prevFlags)
	os.Exit(m.Run())
}

// attachLogger returns a context carrying l as its logger (see the var block). Only TestMain may call it: it changes
// the process-wide default logger.
func attachLogger(l *slog.Logger) context.Context {
	baselog.Set(l)
	return context.Attach(context.Background())
}

// sessionCtx is the context a test helper makes its sessions with: quietCtx under a benchmark, tb.Context() under a
// test.
func sessionCtx(tb testing.TB) context.Context {
	if _, ok := tb.(*testing.B); ok {
		return quietCtx
	}
	return tb.Context()
}

// recordHandler is a slog.Handler that records the messages of the records it handles, all of them or, with watch set,
// only those starting with watch, and forwards every record to next when next is set.
type recordHandler struct {
	watch string
	next  slog.Handler

	mu     gsync.Mutex
	msgs   []string
	levels []slog.Level
}

func (h *recordHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordHandler) Handle(ctx context.Context, r slog.Record) error {
	if h.watch == "" || strings.HasPrefix(r.Message, h.watch) {
		h.mu.Lock()
		h.msgs = append(h.msgs, r.Message)
		h.levels = append(h.levels, r.Level)
		h.mu.Unlock()
	}
	if h.next == nil {
		return nil
	}
	return h.next.Handle(ctx, r)
}

func (h *recordHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *recordHandler) WithGroup(string) slog.Handler { return h }

// count returns how many recorded messages equal msg.
func (h *recordHandler) count(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, m := range h.msgs {
		if m == msg {
			n++
		}
	}
	return n
}

// countAt returns how many recorded messages at level have the prefix prefix ("" matches every message).
func (h *recordHandler) countAt(level slog.Level, prefix string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for i, m := range h.msgs {
		if h.levels[i] == level && strings.HasPrefix(m, prefix) {
			n++
		}
	}
	return n
}

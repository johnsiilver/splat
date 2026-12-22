package yamux

import (
	"fmt"
	"net"
	"time"

	gcontext "github.com/gostdlib/base/context"
	"github.com/johnsiilver/splat/errors"
)

// Config is used to tune the Yamux session
type Config struct {
	// AcceptBacklog is used to limit how many streams may be
	// waiting an accept.
	AcceptBacklog int

	// PingBacklog is used to limit how many ping acks we can queue.
	PingBacklog int

	// EnableKeepalive is used to do a period keep alive
	// messages using a ping.
	EnableKeepAlive bool

	// KeepAliveInterval is how long the session may go without reading a byte before it pings the peer. While
	// EnableKeepAlive is set it must be at least 10 ms (minKeepAliveInterval): the keepalive ticks every
	// KeepAliveInterval/4.
	KeepAliveInterval time.Duration

	// MeasureRTTInterval is how often to re-measure the round trip time. It must be positive (it drives a ticker).
	MeasureRTTInterval time.Duration

	// ConnectionWriteTimeout is meant to be a "safety valve" timeout after
	// we which will suspect a problem with the underlying connection and
	// close it. This is only applied to writes, where's there's generally
	// an expectation that things will move along quickly. It must be positive: the write deadlines and the ping's
	// pong-wait windows are built from it, and zero would time every write and every ping out at once.
	ConnectionWriteTimeout time.Duration

	// DirectWrite lets the caller send small frames on an idle Unix stream socket without waking the send loop.
	// The limit is 16 KiB or half the socket's send buffer, whichever is smaller. A frame that would block is queued;
	// after a partial write, the send loop finishes the frame before writing any others. Off by default; supported
	// on macOS and Linux.
	DirectWrite bool

	// MaxIncomingStreams is maximum number of concurrent incoming streams
	// that we accept. If the peer tries to open more streams, those will be
	// reset immediately. Zero is valid: the session accepts no incoming stream (every SYN from the peer is answered
	// with an RST) and only opens streams of its own.
	MaxIncomingStreams uint32

	// InitialStreamWindowSize is used to control the initial
	// window size that we allow for a stream.
	InitialStreamWindowSize uint32

	// MaxStreamWindowSize is used to control the maximum
	// window size that we allow for a stream.
	MaxStreamWindowSize uint32

	// ReadBufSize controls the size of the read buffer.
	//
	// Set to 0 to disable it.
	ReadBufSize int

	// MaxMessageSize is the maximum size of a message that we'll send on a
	// stream. This ensures that a single stream doesn't hog a connection.
	//
	// It is the send-side frame size, header included: a DATA frame this session sends carries at most
	// MaxMessageSize - 12 bytes of payload. MaxReceiveFrameSize is the receive-side limit, on the payload alone, so a
	// session talking to a splat peer needs MaxReceiveFrameSize >= the peer's MaxMessageSize - 12.
	MaxMessageSize uint32

	// MaxReceiveFrameSize is the largest DATA frame payload the session accepts from its peer; a larger frame is a
	// protocol violation that closes the session (ErrFrameTooLarge). It bounds how long one frame can hold the receive
	// loop (nothing else, pongs included, is read while a frame arrives) and how much one 12-byte header can make the
	// receiver allocate.
	//
	// yamux has no settings exchange, so the limit is unilateral: the peer is not told, and a peer that sends larger
	// frames loses the session. It must therefore be at least the peer's send-side frame size: for a splat peer that is
	// its MaxMessageSize minus the 12-byte header; HashiCorp yamux sends frames as large as the stream window allows,
	// so interop with it needs the limit at or above the window. DefaultConfig sets 256 KiB, the largest frame a
	// conformant peer can send before any window growth. VerifyConfig rejects a value below 1024.
	MaxReceiveFrameSize uint32

	// pongWindow, when a test sets it, replaces the timer of each window Ping waits for its pong: Ping arms a window
	// by calling it and ends the window when the channel it returned delivers. Nil outside tests.
	pongWindow func() <-chan time.Time

	// pingJoined, when a test sets it, runs in Ping when the call joins a ping already in flight, just before it waits
	// for that ping's verdict. Nil outside tests.
	pingJoined func()
}

// DefaultConfig is used to return a default configuration
func DefaultConfig() *Config {
	return &Config{
		AcceptBacklog:           256,
		PingBacklog:             32,
		EnableKeepAlive:         true,
		KeepAliveInterval:       30 * time.Second,
		MeasureRTTInterval:      30 * time.Second,
		ConnectionWriteTimeout:  10 * time.Second,
		MaxIncomingStreams:      1000,
		InitialStreamWindowSize: initialStreamWindow,
		MaxStreamWindowSize:     maxStreamWindow,
		ReadBufSize:             4096,
		MaxMessageSize:          64 * 1024,
		MaxReceiveFrameSize:     initialStreamWindow,
	}
}

// minKeepAliveInterval is the smallest KeepAliveInterval VerifyConfig accepts while keepalives are on. The keepalive
// timer ticks every KeepAliveInterval/keepaliveTicks, so an interval below keepaliveTicks nanoseconds gives a zero tick
// (a timer that fires back to back); 10 ms (2.5 ms ticks) keeps the timer cheap and is still far below any useful
// liveness interval, which must outlast a ping round trip.
const minKeepAliveInterval = 10 * time.Millisecond

// VerifyConfig is used to verify the sanity of configuration. Every error it returns matches ErrInvalidConfig (Category
// Request, Type InvalidConfig), names the field and the value it refused, and wraps errors.ErrPermanent: the same
// Config can never pass, so retrying cannot help.
func VerifyConfig(config *Config) error {
	switch {
	case config.AcceptBacklog <= 0:
		return invalidConfig("AcceptBacklog must be positive, got %d", config.AcceptBacklog)
	case config.EnableKeepAlive && config.KeepAliveInterval < minKeepAliveInterval:
		return invalidConfig("KeepAliveInterval must be at least %s while EnableKeepAlive is set, got %s", minKeepAliveInterval, config.KeepAliveInterval)
	case config.MeasureRTTInterval <= 0:
		return invalidConfig("MeasureRTTInterval must be positive, got %s", config.MeasureRTTInterval)
	case config.ConnectionWriteTimeout <= 0:
		return invalidConfig("ConnectionWriteTimeout must be positive, got %s", config.ConnectionWriteTimeout)
	case config.InitialStreamWindowSize < initialStreamWindow:
		return invalidConfig("InitialStreamWindowSize must be at least %d, got %d", initialStreamWindow, config.InitialStreamWindowSize)
	case config.MaxStreamWindowSize < config.InitialStreamWindowSize:
		return invalidConfig("MaxStreamWindowSize (%d) must be at least InitialStreamWindowSize (%d)", config.MaxStreamWindowSize, config.InitialStreamWindowSize)
	case config.MaxMessageSize < 1024:
		return invalidConfig("MaxMessageSize must be at least 1024, got %d", config.MaxMessageSize)
	case config.MaxReceiveFrameSize < 1024:
		return invalidConfig("MaxReceiveFrameSize must be at least 1024, got %d", config.MaxReceiveFrameSize)
	case config.PingBacklog < 1:
		return invalidConfig("PingBacklog must be positive, got %d", config.PingBacklog)
	}
	return nil
}

// invalidConfig returns VerifyConfig's error for a refused field: Category CatRequest and Type TypeInvalidConfig, as
// ErrInvalidConfig, so errors.Is matches it, with a message from format and args, wrapping errors.ErrPermanent. A
// config error is rare (it ends Client or Server before a session exists), so it is built here, not ahead.
func invalidConfig(format string, args ...any) error {
	msg := fmt.Errorf("invalid config: "+format+": %w", append(args, errors.ErrPermanent)...)
	return errors.E(gcontext.Background(), errors.CatRequest, errors.TypeInvalidConfig, msg, errors.WithCallNum(3))
}

// Server is used to initialize a new server-side connection.
// There must be at most one server-side connection. If a nil config is
// provided, the DefaultConfiguration will be used.
//
// ctx supplies, for the whole life of the session, its logger (context.Log), the MeterProvider of the session's pool
// metrics and whatever other values it carries (attributes, tracing); ctx is a github.com/gostdlib/base/context
// Context. Cancelling ctx, or its deadline passing, does NOT close the session: the session keeps ctx's values only
// (context.WithoutCancel). The session's goroutines (its loops and deferred sends) run on a sub-pool of the default
// worker pool (worker.Default().Sub, metrics under "yamux"): a pool set on ctx (context.Pool) is not used. A session
// ends with Close or CloseWithError, or when its peer or its keepalive ends it. ctx must be non-nil: a nil ctx panics, as the context package's own constructors do.
func Server(ctx gcontext.Context, conn net.Conn, config *Config, mm func() (MemoryManager, error)) (*Session, error) {
	return start(ctx, conn, config, false, mm)
}

// Client is used to initialize a new client-side connection.
// There must be at most one client-side connection. ctx is as for Server: it supplies the session's logger, the
// MeterProvider of its pool metrics and other values for the session's whole life, cancelling it does NOT close the
// session, the session's goroutines run on a sub-pool of the default worker pool (not a pool set on ctx), and it must
// be non-nil.
func Client(ctx gcontext.Context, conn net.Conn, config *Config, mm func() (MemoryManager, error)) (*Session, error) {
	return start(ctx, conn, config, true, mm)
}

// start is Client (client true) and Server: it verifies config, DefaultConfig when nil, and starts the session.
func start(ctx gcontext.Context, conn net.Conn, config *Config, client bool, mm func() (MemoryManager, error)) (*Session, error) {
	if config == nil {
		config = DefaultConfig()
	}
	if err := VerifyConfig(config); err != nil {
		return nil, err
	}
	return newSession(ctx, config, conn, client, mm), nil
}

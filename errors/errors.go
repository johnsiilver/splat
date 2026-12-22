// Package errors is the error taxonomy of the splat module, built on github.com/gostdlib/base/errors. Every error a
// package of this module returns is an Error stamped with a Category (the broad class) and a Type (the specific
// error) from this package, and errors.Is matches two Errors when both are equal. It re-exports the standard errors
// API (Is, As, AsType, New, Join, Unwrap) and the base API (Error, ErrPermanent, EOption, With*), so the module's
// packages import only this one as errors. It must not import the root package.
//
// YOU MUST RUN GO GENERATE OR THIS PACKAGE WILL NOT COMPILE!!!
package errors

import (
	"log/slog"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Category -linecomment

// Category is the broad class of an error.
type Category uint8

// Category implements github.com/gostdlib/base/errors.Category.
func (c Category) Category() string {
	return c.String()
}

const (
	// UnknownCategory is an unclassified error. No error of this module carries it: it marks a bug.
	UnknownCategory Category = 0 // Unknown
	// CatProtocol is a protocol violation by the peer. A session that ends with one sends a protocol-error GoAway.
	CatProtocol Category = 1 // Protocol
	// CatTimeout is a deadline or a timeout that passed.
	CatTimeout Category = 2 // Timeout
	// CatClosed is a stream or session that was closed, reset or sent away.
	CatClosed Category = 3 // Closed
	// CatRequest is an invalid argument or configuration, or a caller's context that ended.
	CatRequest Category = 4 // Request
	// CatResource is a resource that ran out: stream IDs, or memory the memory manager refused.
	CatResource Category = 5 // Resource
	// CatTransport is a failure of the underlying connection or transport.
	CatTransport Category = 6 // Transport
	// CatInternal is an internal condition that no caller sees.
	CatInternal Category = 7 // Internal
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Type -linecomment

// Type is the specific error within a Category.
type Type uint16

// Type implements github.com/gostdlib/base/errors.Type.
func (t Type) Type() string {
	return t.String()
}

const (
	// UnknownType is an unclassified error. No error of this module carries it: it marks a bug.
	UnknownType Type = 0 // Unknown

	// TypeInvalidVersion is a frame with a protocol version we do not speak (CatProtocol).
	TypeInvalidVersion Type = 1 // InvalidVersion
	// TypeInvalidMsgType is a frame with an unknown message type (CatProtocol).
	TypeInvalidMsgType Type = 2 // InvalidMsgType
	// TypeDuplicateStream is a peer that opened a stream ID already in use (CatProtocol).
	TypeDuplicateStream Type = 3 // DuplicateStream
	// TypeInvalidStreamID is a peer that opened a stream with an ID it may not use (CatProtocol).
	TypeInvalidStreamID Type = 4 // InvalidStreamID
	// TypeRecvWindowExceeded is a DATA frame larger than what is left of the receive window (CatProtocol).
	TypeRecvWindowExceeded Type = 5 // RecvWindowExceeded
	// TypeFrameTooLarge is a DATA frame larger than the receive frame limit (CatProtocol).
	TypeFrameTooLarge Type = 6 // FrameTooLarge
	// TypeSendWindowOverflow is a window update that would overflow the send window (CatProtocol).
	TypeSendWindowOverflow Type = 7 // SendWindowOverflow

	// TypeDeadline is an I/O deadline, or a caller's context deadline, that passed (CatTimeout).
	TypeDeadline Type = 8 // Deadline
	// TypeConnectionWriteTimeout is a write to the connection that hit the write timeout (CatTimeout).
	TypeConnectionWriteTimeout Type = 9 // ConnectionWriteTimeout
	// TypeKeepAliveTimeout is a keepalive ping that got no pong (CatTimeout).
	TypeKeepAliveTimeout Type = 10 // KeepAliveTimeout
	// TypePingTimeout is a ping whose pong did not come (CatTimeout).
	TypePingTimeout Type = 11 // PingTimeout

	// TypeStreamClosed is a write to a stream closed for writing (CatClosed).
	TypeStreamClosed Type = 12 // StreamClosed
	// TypeStreamReset is a stream reset, locally or by the peer, or by its session ending (CatClosed).
	TypeStreamReset Type = 13 // StreamReset
	// TypeReadAbandoned is a stream whose read half broke when a direct read left mid-frame (CatClosed).
	TypeReadAbandoned Type = 14 // ReadAbandoned
	// TypeSessionShutdown is a session closed locally, with or without a GoAway (CatClosed).
	TypeSessionShutdown Type = 15 // SessionShutdown
	// TypeRemoteGoAway is a GoAway from the peer (CatClosed).
	TypeRemoteGoAway Type = 16 // RemoteGoAway

	// TypeInvalidConfig is a configuration that was refused (CatRequest).
	TypeInvalidConfig Type = 17 // InvalidConfig
	// TypeCanceled is a caller's context that was canceled (CatRequest).
	TypeCanceled Type = 18 // Canceled

	// TypeStreamsExhausted is a session with no stream IDs left to issue (CatResource).
	TypeStreamsExhausted Type = 19 // StreamsExhausted
	// TypeMemoryReservation is a memory manager that could not be created or refused a reservation (CatResource).
	TypeMemoryReservation Type = 20 // MemoryReservation

	// TypeTransportClosed is a transport or listener that is closed (CatTransport).
	TypeTransportClosed Type = 21 // TransportClosed
	// TypeConnRead is a read from the connection that failed (CatTransport).
	TypeConnRead Type = 22 // ConnRead
	// TypeConnWrite is a write to the connection that failed (CatTransport).
	TypeConnWrite Type = 23 // ConnWrite

	// TypeSendLoopDone is a session's send loop that ended; it never leaves the package (CatInternal).
	TypeSendLoopDone Type = 24 // SendLoopDone
)

// E stamps msg with Category c and Type t (see github.com/gostdlib/base/errors.E). If msg is already an Error it is
// returned unchanged. ctx must not be nil.
func E(ctx context.Context, c Category, t Type, msg error, options ...EOption) Error {
	// Because we are wrapping errors.E(), we need to change which stack frame we get our line number from. A caller's
	// own WithCallNum comes later and wins.
	opts := make([]errors.EOption, 0, len(options)+1)
	opts = append(opts, WithCallNum(2))
	opts = append(opts, options...)

	return errors.E(ctx, c, t, msg, opts...)
}

// GoAway returns the Error of a session that went away: Category CatClosed with TypeRemoteGoAway when remote (the peer
// sent the GoAway), else TypeSessionShutdown. msg is the detail (the root package passes its *GoAwayError). A GoAway
// also resets every stream of the session, so the Error also matches a CatClosed/TypeStreamReset target under Is, as
// well as its own Category and Type.
func GoAway(ctx context.Context, remote bool, msg error) Error {
	switch remote {
	case true:
		e := E(ctx, CatClosed, TypeRemoteGoAway, msg, WithCallNum(3))
		e.IsFunc = isRemoteGoAway
		return e
	default:
		e := E(ctx, CatClosed, TypeSessionShutdown, msg, WithCallNum(3))
		e.IsFunc = isSessionShutdown
		return e
	}
}

// isRemoteGoAway is the Is of a remote GoAway's Error: true for a CatClosed target of TypeRemoteGoAway or
// TypeStreamReset.
func isRemoteGoAway(target error) bool {
	return isClosedAs(target, TypeRemoteGoAway)
}

// isSessionShutdown is the Is of a local GoAway's Error: true for a CatClosed target of TypeSessionShutdown or
// TypeStreamReset.
func isSessionShutdown(target error) bool {
	return isClosedAs(target, TypeSessionShutdown)
}

// isClosedAs reports whether target is an Error of Category CatClosed and Type t or TypeStreamReset. It is pure and
// total: a target that is not an Error is false.
func isClosedAs(target error, t Type) bool {
	te, ok := target.(Error)
	if !ok || te.Category != CatClosed {
		return false
	}
	return te.Type == t || te.Type == TypeStreamReset
}

// LogAttrer is an interface that can be implemented by an error to return a list of attributes used in logging.
type LogAttrer = errors.LogAttrer

// TraceAttrer is an interface that can be implemented by an error to return a list of attributes used in tracing.
type TraceAttrer = errors.TraceAttrer

// Error is the error type of this module. Error implements github.com/gostdlib/base/errors.E .
type Error = errors.Error

// ErrPermanent indicates an error is permanent and cannot be retried. It should not be used directly, but wrapped in
// another error (fmt.Errorf("%w: %w", err, ErrPermanent)). You can determine if an error is permanent with
// Is(err, ErrPermanent).
var ErrPermanent = errors.ErrPermanent

// EOption is an optional argument for E().
type EOption = errors.EOption

// WithSuppressTraceErr will prevent the trace as being recorded with an error status. The trace will still receive the
// error message. This is useful for errors that are retried and you only want to get a status of error if the error is
// not resolved.
func WithSuppressTraceErr() EOption {
	return errors.WithSuppressTraceErr()
}

// WithCallNum is used if you need to set the runtime.CallNum() in order to get the correct filename and line. This can
// happen if you create a call wrapper around E(), because you would then need to look up one more stack frame for
// every wrapper. This defaults to 1 which sets to the frame of the caller of E().
func WithCallNum(i int) EOption {
	return errors.WithCallNum(i)
}

// WithStackTrace will add a stack trace to the error. This is useful for debugging in certain rare cases. This is not
// recommended for general use as it can cause performance issues when errors are created frequently.
func WithStackTrace() EOption {
	return errors.WithStackTrace()
}

// WithAttrs adds the given attributes to the error. These attributes will be included in logging output. This is in
// addition to any attributes that are in the Context.
func WithAttrs(attrs ...slog.Attr) EOption {
	return errors.WithAttrs(attrs...)
}

// WithLogLevel sets the log level that should be used when logging this error. By default this is slog.LevelError,
// but in some cases you may want to log at a different level, such as slog.LevelWarn for a retryable error. Note that
// this does not affect the trace status, which will still be recorded as an error unless WithSuppressTraceErr() is
// used.
func WithLogLevel(level Level) EOption {
	return errors.WithLogLevel(level)
}

// Level is the importance or severity of a log event. The higher the level, the more important or severe the event.
type Level = errors.Level

// Names for common levels.
const (
	LevelDebug = errors.LevelDebug
	LevelInfo  = errors.LevelInfo
	LevelWarn  = errors.LevelWarn
	LevelError = errors.LevelError
)

// Everything below here is a wrapper around the stdlib errors package. We do this to prevent having to import the
// stdlib errors package in every file that needs it.

// ErrUnsupported indicates that a requested operation cannot be performed, because it is unsupported. For example, a
// call to [os.Link] when using a file system that does not support hard links.
var ErrUnsupported = errors.ErrUnsupported

// New returns an error that formats as the given text.
func New(text string) error {
	return errors.New(text)
}

// Unwrap returns the result of calling the Unwrap method on err, if err's type contains an Unwrap method returning
// error. Otherwise, Unwrap returns nil.
func Unwrap(err error) error {
	return errors.Unwrap(err)
}

// Is reports whether any error in err's chain matches target.
func Is(err, target error) bool {
	return errors.Is(err, target)
}

// As finds the first error in err's chain that matches target, and if so, sets target to that error value and returns
// true.
func As(err error, target any) bool {
	return errors.As(err, target)
}

// AsType finds the first error in err's tree that matches the type E, and if one is found, returns that error value
// and true. Otherwise, it returns the zero value of E and false.
func AsType[E error](err error) (E, bool) {
	return errors.AsType[E](err)
}

// Join returns an error that wraps the given errors. Any nil error values are discarded. Join returns nil if every
// value in errs is nil.
func Join(err ...error) error {
	return errors.Join(err...)
}

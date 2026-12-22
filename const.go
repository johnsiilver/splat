package yamux

import (
	"encoding/binary"
	"fmt"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/johnsiilver/splat/errors"
)

// timeoutError is the type of the three timeout sentinels (ErrTimeout, ErrConnectionWriteTimeout and
// ErrKeepAliveTimeout), and the one deliberate exception to "every error of this package is an errors.Error". A Stream
// is a net.Conn, and code layered on a net.Conn (crypto/tls, net/http, bufio users) decides whether a connection is
// still usable with a plain type assertion, err.(net.Error) or os.IsTimeout(err), neither of which unwraps. An
// errors.Error has no Timeout or Temporary method, so the timeouts ride in this pointer type, which holds the
// errors.Error that places them in the taxonomy (Unwrap returns it) and adds the two net.Error methods. Being a pointer,
// errors.Is(err, ErrTimeout) holds by identity for the sentinel returned bare or %w-wrapped.
type timeoutError struct {
	err       errors.Error
	temporary bool
}

// newTimeoutError returns a timeout sentinel of Category CatTimeout and Type t; temporary is what Temporary reports.
// It runs once per sentinel, at package initialization.
func newTimeoutError(t errors.Type, msg string, temporary bool) *timeoutError {
	return &timeoutError{err: errors.E(context.Background(), errors.CatTimeout, t, errors.New(msg), errors.WithCallNum(3)), temporary: temporary}
}

func (e *timeoutError) Error() string { return e.err.Error() }

// Unwrap returns the errors.Error that carries the sentinel's Category and Type.
func (e *timeoutError) Unwrap() error { return e.err }

// Timeout implements net.Error: it is always true.
func (e *timeoutError) Timeout() bool { return true }

// Temporary implements net.Error.
func (e *timeoutError) Temporary() bool { return e.temporary }

// sentinel returns an errors.Error of Category c and Type t with message msg. It runs once per sentinel, at package
// initialization: the sentinels are returned bare on hot paths, where building an Error per return would cost a caller
// lookup, a clock read and allocations.
func sentinel(c errors.Category, t errors.Type, msg string) errors.Error {
	return errors.E(context.Background(), c, t, errors.New(msg), errors.WithCallNum(3))
}

// GoAwayError is the detail of a session that went away: ErrorCode is the GoAway's code, Remote reports that the peer
// sent it. It rides as the Msg of an errors.Error of Category CatClosed and Type TypeRemoteGoAway (Remote) or
// TypeSessionShutdown, which also matches ErrStreamReset under errors.Is (a GoAway resets every stream). Get it with
// errors.As.
type GoAwayError struct {
	ErrorCode uint32
	Remote    bool
}

func (e *GoAwayError) Error() string {
	if e.Remote {
		return fmt.Sprintf("remote sent go away, code: %d", e.ErrorCode)
	}
	return fmt.Sprintf("sent go away, code: %d", e.ErrorCode)
}

func (e *GoAwayError) Timeout() bool {
	return false
}

func (e *GoAwayError) Temporary() bool {
	return false
}

// goAwayErr returns the error of a GoAway with code, sent by the peer when remote. ctx is the session's.
func goAwayErr(ctx context.Context, code uint32, remote bool) errors.Error {
	return errors.GoAway(ctx, remote, &GoAwayError{ErrorCode: code, Remote: remote})
}

// sessionResetErr returns the error every stream of a closing session is reset with, from the session's error cause.
// A GoAway (errors.As finds a *GoAwayError) already matches ErrStreamReset and is returned as it is; any other cause is
// wrapped in an error of Category CatClosed and Type TypeStreamReset that keeps it in the chain. ctx is the session's.
func sessionResetErr(ctx context.Context, cause error) error {
	var goAway *GoAwayError
	if errors.As(cause, &goAway) {
		return cause
	}
	return errors.E(ctx, errors.CatClosed, errors.TypeStreamReset, fmt.Errorf("stream reset: connection closed: %w", cause), errors.WithCallNum(3))
}

// keepaliveErr returns the error a session ends with when its keepalive ping failed with err: Category CatTimeout and
// Type TypeKeepAliveTimeout, wrapping both ErrKeepAliveTimeout and err (a *PingTimeoutError's Error, ErrTimeout). ctx is
// the session's.
func keepaliveErr(ctx context.Context, err error) errors.Error {
	return errors.E(ctx, errors.CatTimeout, errors.TypeKeepAliveTimeout, fmt.Errorf("%w: %w", ErrKeepAliveTimeout, err), errors.WithCallNum(3))
}

// writeTimeoutErr returns the error a session ends with when its write to the connection timed out with err: Category
// CatTimeout and Type TypeConnectionWriteTimeout, wrapping both ErrConnectionWriteTimeout (which valve tripped) and err
// (what the connection reported). ctx is the session's.
func writeTimeoutErr(ctx context.Context, err error) errors.Error {
	return errors.E(ctx, errors.CatTimeout, errors.TypeConnectionWriteTimeout, fmt.Errorf("%w: %w", ErrConnectionWriteTimeout, err), errors.WithCallNum(3))
}

// pingTimeoutErr returns Ping's error when its pong did not come after windows windows, bytes bytes read since the
// ping: Category CatTimeout and Type TypePingTimeout around a *PingTimeoutError. ctx is the session's.
func pingTimeoutErr(ctx context.Context, windows int, bytes uint64) errors.Error {
	return errors.E(ctx, errors.CatTimeout, errors.TypePingTimeout, &PingTimeoutError{Windows: windows, Bytes: bytes}, errors.WithCallNum(3))
}

// A StreamError is the detail of the error returned from Read and Write calls after the stream is reset with an error
// code: ErrorCode is the code, Remote reports that the peer sent the reset. It rides as the Msg of an errors.Error of
// Category CatClosed and Type TypeStreamReset, so errors.Is(err, ErrStreamReset) holds; get it with errors.As.
type StreamError struct {
	ErrorCode uint32
	Remote    bool
}

func (s *StreamError) Error() string {
	if s.Remote {
		return fmt.Sprintf("stream reset by remote, error code: %d", s.ErrorCode)
	}
	return fmt.Sprintf("stream reset, error code: %d", s.ErrorCode)
}

// streamResetErr returns the error of a stream reset with code, by the peer when remote. ctx is the session's.
func streamResetErr(ctx context.Context, code uint32, remote bool) errors.Error {
	return errors.E(ctx, errors.CatClosed, errors.TypeStreamReset, &StreamError{ErrorCode: code, Remote: remote}, errors.WithCallNum(3))
}

// The sentinels. Each is built once, at package initialization, and held as an error so the errors.Error value is boxed
// once: assigning or returning one copies an interface, never allocates. Match them with errors.Is, never ==: all but
// the three timeouts hold errors.Error values, which == cannot compare (it panics). An error that carries detail (the numbers of
// a protocol violation, the field of a refused config, a reset or GoAway code, the connection's own error) is a
// separate errors.Error with the sentinel's Category and Type, which errors.Is matches to the sentinel.
var (
	// ErrInvalidVersion (Protocol/InvalidVersion) ends a session whose peer sent a frame with a protocol version we
	// do not speak.
	ErrInvalidVersion error = sentinel(errors.CatProtocol, errors.TypeInvalidVersion, "invalid protocol version")

	// ErrInvalidMsgType (Protocol/InvalidMsgType) ends a session whose peer sent a frame with an unknown message
	// type.
	ErrInvalidMsgType error = sentinel(errors.CatProtocol, errors.TypeInvalidMsgType, "invalid msg type")

	// ErrSessionShutdown (Closed/SessionShutdown) is returned by every operation on a session closed locally (Close).
	// It is a GoAway error: errors.As finds a *GoAwayError (code goAwayNormal, not Remote) and it also matches
	// ErrStreamReset. A CloseWithError's error, whatever its code, matches it too.
	ErrSessionShutdown error = goAwayErr(context.Background(), goAwayNormal, false)

	// ErrStreamsExhausted (Resource/StreamsExhausted) is returned by OpenStream when the session has no more stream
	// IDs to issue.
	ErrStreamsExhausted error = sentinel(errors.CatResource, errors.TypeStreamsExhausted, "streams exhausted")

	// ErrDuplicateStream (Protocol/DuplicateStream) ends a session whose peer opened a stream ID already in use.
	ErrDuplicateStream error = sentinel(errors.CatProtocol, errors.TypeDuplicateStream, "duplicate stream initiated")

	// ErrInvalidStreamID (Protocol/InvalidStreamID) ends a session whose peer opened a stream with an ID it may not
	// use: the session ID 0, or an ID of our own parity (both endpoints are clients, or both servers).
	ErrInvalidStreamID error = sentinel(errors.CatProtocol, errors.TypeInvalidStreamID, "invalid stream ID initiated")

	// ErrRecvWindowExceeded (Protocol/RecvWindowExceeded) is matched by the error that ends a session whose peer sent
	// a DATA frame larger than what is left of the stream's receive window; that error names the numbers.
	ErrRecvWindowExceeded error = sentinel(errors.CatProtocol, errors.TypeRecvWindowExceeded, "recv window exceeded")

	// ErrFrameTooLarge (Protocol/FrameTooLarge) is matched by the error that ends a session whose peer sent a DATA
	// frame with a payload larger than Config.MaxReceiveFrameSize; that error names the numbers.
	ErrFrameTooLarge error = sentinel(errors.CatProtocol, errors.TypeFrameTooLarge, "frame too large")

	// ErrSendWindowOverflow (Protocol/SendWindowOverflow) is matched by the error that ends a session whose peer sent
	// a window update that would take a stream's send window past math.MaxUint32; that error names the numbers.
	ErrSendWindowOverflow error = sentinel(errors.CatProtocol, errors.TypeSendWindowOverflow, "send window overflow")

	// ErrTimeout (Timeout/Deadline) is returned when an I/O deadline passes. It is a net.Error with Timeout() and
	// Temporary() true, so os.IsTimeout and a err.(net.Error) assertion report it (see timeoutError).
	ErrTimeout error = newTimeoutError(errors.TypeDeadline, "i/o deadline reached", true)

	// ErrStreamClosed (Closed/StreamClosed) is returned by a write to a stream closed for writing.
	ErrStreamClosed error = sentinel(errors.CatClosed, errors.TypeStreamClosed, "stream closed")

	// ErrReadAbandoned (Closed/ReadAbandoned) is returned by every Read, ReadOwned and ReadDirect after a ReadDirect
	// left while the stream was reading a DATA frame straight into its buffer (its deadline fired, or the read half
	// closed, mid-fill, plan D4-a): that frame's bytes went into a buffer the stream kept and released, so the stream
	// cannot go on without a gap. Read never parks its buffer and so never abandons one.
	ErrReadAbandoned error = sentinel(errors.CatClosed, errors.TypeReadAbandoned, "stream read abandoned while a frame was read into its buffer")

	// ErrRemoteGoAway (Closed/RemoteGoAway) is returned by OpenStream after the peer sent a GoAway with code
	// goAwayNormal (0). It is a GoAway error: errors.As finds a *GoAwayError (Remote) and it also matches
	// ErrStreamReset. A remote GoAway with any other code, which ends the session, matches it too.
	ErrRemoteGoAway error = goAwayErr(context.Background(), goAwayNormal, true)

	// ErrStreamReset (Closed/StreamReset) is matched by every error of a reset stream: a reset without a code
	// (CloseRead, a peer's RST on a DATA frame), a reset with a code (errors.As finds the *StreamError), a session
	// close (which wraps the session's error) and a GoAway.
	ErrStreamReset error = sentinel(errors.CatClosed, errors.TypeStreamReset, "stream reset")

	// ErrConnectionWriteTimeout (Timeout/ConnectionWriteTimeout) is wrapped, with the connection's own error, by the
	// error that ends a session whose write to the connection hit the ConnectionWriteTimeout "safety valve". It is a
	// net.Error with Timeout() true and Temporary() false (see timeoutError).
	ErrConnectionWriteTimeout error = newTimeoutError(errors.TypeConnectionWriteTimeout, "connection write timeout", false)

	// ErrKeepAliveTimeout (Timeout/KeepAliveTimeout) is wrapped, with the *PingTimeoutError that says why, by the
	// error that ends a session after a missed keepalive. It is a net.Error with Timeout() true and Temporary() false
	// (see timeoutError).
	ErrKeepAliveTimeout error = newTimeoutError(errors.TypeKeepAliveTimeout, "keepalive timeout", false)

	// ErrInvalidConfig (Request/InvalidConfig) is matched by every error VerifyConfig returns (and so by Client and
	// Server for a bad Config); the message names the field and the value that was refused. Those errors also wrap
	// errors.ErrPermanent: retrying with the same Config cannot succeed.
	ErrInvalidConfig error = sentinel(errors.CatRequest, errors.TypeInvalidConfig, "invalid config")

	// errSendLoopDone (Internal/SendLoopDone) says that the send loop ended; it never becomes a session's error.
	errSendLoopDone error = sentinel(errors.CatInternal, errors.TypeSendLoopDone, "send loop done")
)

// isProtocolErr reports whether err, which ended the receive loop, is a protocol violation by the peer: the first
// errors.Error in its chain has Category CatProtocol (ErrInvalidVersion, ErrInvalidMsgType, ErrInvalidStreamID,
// ErrDuplicateStream, ErrFrameTooLarge, ErrRecvWindowExceeded, ErrSendWindowOverflow, or a detail form of one). A
// connection failure, io.EOF, a remote GoAway and a local shutdown are not.
func isProtocolErr(err error) bool {
	var e errors.Error
	return errors.As(err, &e) && e.Category == errors.CatProtocol
}

// classify returns err as an error of this package: nil for nil; err itself when it already is one (an errors.Error,
// or a timeout sentinel); else err, which came from the connection, wrapped as Category CatTransport and Type t
// (TypeConnRead or TypeConnWrite) with err kept in the chain, so errors.Is and errors.As still find it (io.EOF,
// io.ErrUnexpectedEOF, a *net.OpError). It runs only when a session or a direct read ends with an error, never per frame.
func classify(ctx context.Context, t errors.Type, err error) error {
	switch err.(type) {
	case nil:
		return nil
	case errors.Error, *timeoutError:
		return err
	}
	return errors.E(ctx, errors.CatTransport, t, err, errors.WithCallNum(3))
}

const (
	// protoVersion is the only version we support
	protoVersion uint8 = 0
)

const (
	// Data is used for data frames. They are followed
	// by length bytes worth of payload.
	typeData uint8 = iota

	// WindowUpdate is used to change the window of
	// a given stream. The length indicates the delta
	// update to the window.
	typeWindowUpdate

	// Ping is sent as a keep-alive or to measure
	// the RTT. The StreamID and Length value are echoed
	// back in the response.
	typePing

	// GoAway is sent to terminate a session. The StreamID
	// should be 0 and the length is an error code.
	typeGoAway
)

const (
	// SYN is sent to signal a new stream. May
	// be sent with a data payload
	flagSYN uint16 = 1 << iota

	// ACK is sent to acknowledge a new stream. May
	// be sent with a data payload
	flagACK

	// FIN is sent to half-close the given stream.
	// May be sent with a data payload.
	flagFIN

	// RST is used to hard close a given stream.
	flagRST
)

const (
	// initialStreamWindow is the initial stream window size.
	// It's not an implementation choice, the value defined in the specification.
	initialStreamWindow = 256 * 1024
	maxStreamWindow     = 16 * 1024 * 1024
	// goAwayWaitTime bounds the write of the GoAway that close sends straight to the connection (CloseWithError, or a
	// protocol violation detected by the receive loop).
	goAwayWaitTime = 100 * time.Millisecond
	// goAwayDrainTime bounds how long close reads, and discards, what the peer still sends after that GoAway and the
	// write-side half-close that follows it, before it closes the connection (see Session.finalGoAway).
	goAwayDrainTime = 100 * time.Millisecond
)

const (
	// goAwayNormal is sent on a normal termination
	goAwayNormal uint32 = iota

	// goAwayProtoErr sent on a protocol error
	goAwayProtoErr

	// goAwayInternalErr sent on an internal error
	goAwayInternalErr
)

const (
	sizeOfVersion  = 1
	sizeOfType     = 1
	sizeOfFlags    = 2
	sizeOfStreamID = 4
	sizeOfLength   = 4
	headerSize     = sizeOfVersion + sizeOfType + sizeOfFlags +
		sizeOfStreamID + sizeOfLength
)

type header [headerSize]byte

func (h header) Version() uint8 {
	return h[0]
}

func (h header) MsgType() uint8 {
	return h[1]
}

func (h header) Flags() uint16 {
	return binary.BigEndian.Uint16(h[2:4])
}

func (h header) StreamID() uint32 {
	return binary.BigEndian.Uint32(h[4:8])
}

func (h header) Length() uint32 {
	return binary.BigEndian.Uint32(h[8:12])
}

func (h header) String() string {
	return fmt.Sprintf("Vsn:%d Type:%d Flags:%d StreamID:%d Length:%d",
		h.Version(), h.MsgType(), h.Flags(), h.StreamID(), h.Length())
}

func encode(msgType uint8, flags uint16, streamID uint32, length uint32) header {
	var h header
	h[0] = protoVersion
	h[1] = msgType
	binary.BigEndian.PutUint16(h[2:4], flags)
	binary.BigEndian.PutUint32(h[4:8], streamID)
	binary.BigEndian.PutUint32(h[8:12], length)
	return h
}

// maxPongWindows is how many windows (ConnectionWriteTimeout each, 10 s by default) Ping waits for its pong while the
// session keeps reading bytes. A window in which no byte arrived ends the wait at once: an idle dead peer is found
// after one window, as before, and a peer that floods and then dies within two windows of its last byte. The bound is
// what catches a peer whose receive side reads but whose ping handling is wedged (its send loop alive, its pong never
// queued): bytes keep coming, but it never answers. 9 windows = 90 s.
//
// The yamux pong rides the control lane, so a legitimate wait is at most one send-loop batch (maxBatchBytes) plus the
// kernel socket buffers, which no cap bounds: at a 100 KB/s floor those can hold tens of seconds, which is what the
// extra windows absorb. A kill loses the session. A semantic change to know about: a session whose peer keeps sending
// bytes but never pongs is now closed after 90 s, not 10 s. The count is of OUR reads: a receive loop that parks (a
// memory manager reservation) stops the count and still looks dead. Not covered either (pre-existing): our own flood
// can hold our ping behind our kernel send buffer while the peer, with a large window, sends nothing back.
const maxPongWindows = 9

// PingTimeoutError is the error Ping returns when its pong did not come: Windows is how many windows it waited, Bytes
// how many bytes the session read after the ping was sent. Windows 1 with Bytes 0 is a silent peer; Windows
// maxPongWindows is a peer that kept sending but never answered. It wraps ErrTimeout.
type PingTimeoutError struct {
	Windows int
	Bytes   uint64
}

func (e *PingTimeoutError) Error() string {
	return fmt.Sprintf("no pong after %d windows, %d bytes read since the ping", e.Windows, e.Bytes)
}

// Unwrap returns ErrTimeout.
func (e *PingTimeoutError) Unwrap() error { return ErrTimeout }

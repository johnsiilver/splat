package yamux

import (
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/splat/errors"
	"github.com/johnsiilver/splat/transport"
)

// classified reports whether err is classified: the first errors.Error in its chain (a timeout sentinel unwraps to its
// own) has a Category and a Type other than Unknown.
func classified(err error) bool {
	var e errors.Error
	if !errors.As(err, &e) {
		return false
	}
	c, ok := e.Category.(errors.Category)
	if !ok || c == errors.UnknownCategory {
		return false
	}
	ty, ok := e.Type.(errors.Type)
	return ok && ty != errors.UnknownType
}

// sentinels are the package's exported sentinels, by name.
var sentinels = []struct {
	name string
	err  error
}{
	{"ErrInvalidVersion", ErrInvalidVersion},
	{"ErrInvalidMsgType", ErrInvalidMsgType},
	{"ErrSessionShutdown", ErrSessionShutdown},
	{"ErrStreamsExhausted", ErrStreamsExhausted},
	{"ErrDuplicateStream", ErrDuplicateStream},
	{"ErrInvalidStreamID", ErrInvalidStreamID},
	{"ErrRecvWindowExceeded", ErrRecvWindowExceeded},
	{"ErrFrameTooLarge", ErrFrameTooLarge},
	{"ErrSendWindowOverflow", ErrSendWindowOverflow},
	{"ErrTimeout", ErrTimeout},
	{"ErrStreamClosed", ErrStreamClosed},
	{"ErrReadAbandoned", ErrReadAbandoned},
	{"ErrRemoteGoAway", ErrRemoteGoAway},
	{"ErrStreamReset", ErrStreamReset},
	{"ErrConnectionWriteTimeout", ErrConnectionWriteTimeout},
	{"ErrKeepAliveTimeout", ErrKeepAliveTimeout},
	{"ErrInvalidConfig", ErrInvalidConfig},
}

// TestSentinels checks every exported sentinel against every other one: each is classified and matches itself, and the
// only cross matches are the documented ones (a GoAway resets every stream, so the two GoAway sentinels match
// ErrStreamReset). Callers branch on these identities: the RPC layer above this package tells a reset (ErrStreamReset)
// from a deadline (ErrTimeout) from a closed session (ErrSessionShutdown, ErrRemoteGoAway).
func TestSentinels(t *testing.T) {
	t.Parallel()

	also := map[string]string{"ErrSessionShutdown": "ErrStreamReset", "ErrRemoteGoAway": "ErrStreamReset"}
	for _, s := range sentinels {
		if !classified(s.err) {
			t.Errorf("TestSentinels(%s): got an unclassified error, want a known Category and Type", s.name)
		}
		for _, target := range sentinels {
			want := s.name == target.name || also[s.name] == target.name
			if got := errors.Is(s.err, target.err); got != want {
				t.Errorf("TestSentinels(%s): errors.Is(%s, %s) == %t, want %t", s.name, s.name, target.name, got, want)
			}
		}
	}
	if !errors.Is(transport.ErrClosed, transport.ErrClosed) || !classified(transport.ErrClosed) {
		t.Errorf("TestSentinels(transport.ErrClosed): want a classified error that matches itself")
	}
}

// TestErrors is the compatibility contract of the errors the package produces: which sentinels errors.Is must and must
// not match, and which detail struct errors.As must find. The typed checks are the contract: the RPC layer above this
// package reads reset and GoAway codes through errors.As and branches on ErrStreamReset, ErrTimeout and io.EOF.
func TestErrors(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	expired, cancelExpired := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancelExpired()
	recvBuf := newSegmentedBuffer(10)

	type matches struct {
		is, not []error
		stream  *StreamError
		goAway  *GoAwayError
		ping    *PingTimeoutError
	}
	tests := []struct {
		name string
		err  error
		want matches
	}{
		{
			name: "Success: the bare ErrTimeout matches itself only",
			err:  ErrTimeout,
			want: matches{is: []error{ErrTimeout}, not: []error{ErrStreamReset, ErrKeepAliveTimeout, ErrConnectionWriteTimeout}},
		},
		{
			name: "Success: the bare ErrStreamReset matches itself and no GoAway",
			err:  ErrStreamReset,
			want: matches{is: []error{ErrStreamReset}, not: []error{ErrSessionShutdown, ErrRemoteGoAway, ErrTimeout, io.EOF}},
		},
		{
			name: "Success: a receive window violation with its numbers matches ErrRecvWindowExceeded",
			err:  recvBuf.checkOverflow(ctx, 11),
			want: matches{is: []error{ErrRecvWindowExceeded}, not: []error{ErrFrameTooLarge, ErrStreamReset}},
		},
		{
			name: "Success: a local stream reset with a code matches ErrStreamReset and carries the code",
			err:  streamResetErr(ctx, 7, false),
			want: matches{is: []error{ErrStreamReset}, not: []error{ErrSessionShutdown, ErrRemoteGoAway, ErrTimeout}, stream: &StreamError{ErrorCode: 7}},
		},
		{
			name: "Success: a remote stream reset with a code matches ErrStreamReset and carries the code",
			err:  streamResetErr(ctx, 9, true),
			want: matches{is: []error{ErrStreamReset}, not: []error{ErrSessionShutdown, ErrRemoteGoAway, ErrTimeout}, stream: &StreamError{ErrorCode: 9, Remote: true}},
		},
		{
			name: "Success: a local GoAway with a code matches ErrSessionShutdown and ErrStreamReset",
			err:  goAwayErr(ctx, 2, false),
			want: matches{is: []error{ErrSessionShutdown, ErrStreamReset}, not: []error{ErrRemoteGoAway, ErrTimeout}, goAway: &GoAwayError{ErrorCode: 2}},
		},
		{
			name: "Success: a remote GoAway with a code matches ErrRemoteGoAway and ErrStreamReset",
			err:  goAwayErr(ctx, 1, true),
			want: matches{is: []error{ErrRemoteGoAway, ErrStreamReset}, not: []error{ErrSessionShutdown, ErrTimeout}, goAway: &GoAwayError{ErrorCode: 1, Remote: true}},
		},
		{
			name: "Success: ErrSessionShutdown carries a local GoAway of code 0",
			err:  ErrSessionShutdown,
			want: matches{is: []error{ErrSessionShutdown, ErrStreamReset}, not: []error{ErrRemoteGoAway}, goAway: &GoAwayError{}},
		},
		{
			name: "Success: ErrRemoteGoAway carries a remote GoAway of code 0",
			err:  ErrRemoteGoAway,
			want: matches{is: []error{ErrRemoteGoAway, ErrStreamReset}, not: []error{ErrSessionShutdown}, goAway: &GoAwayError{Remote: true}},
		},
		{
			name: "Success: a session close after a keepalive timeout resets streams and keeps the cause",
			err:  sessionResetErr(ctx, keepaliveErr(ctx, pingTimeoutErr(ctx, 1, 0))),
			want: matches{
				is:   []error{ErrStreamReset, ErrKeepAliveTimeout, ErrTimeout},
				not:  []error{ErrSessionShutdown, ErrRemoteGoAway, ErrConnectionWriteTimeout},
				ping: &PingTimeoutError{Windows: 1},
			},
		},
		{
			name: "Success: a session close after a short read resets streams and keeps io.ErrUnexpectedEOF",
			err:  sessionResetErr(ctx, classify(ctx, errors.TypeConnRead, io.ErrUnexpectedEOF)),
			want: matches{is: []error{ErrStreamReset, io.ErrUnexpectedEOF}, not: []error{ErrTimeout, ErrSessionShutdown, io.EOF}},
		},
		{
			name: "Success: a session close by a remote GoAway resets streams with the GoAway itself",
			err:  sessionResetErr(ctx, goAwayErr(ctx, 3, true)),
			want: matches{is: []error{ErrStreamReset, ErrRemoteGoAway}, not: []error{ErrSessionShutdown}, goAway: &GoAwayError{ErrorCode: 3, Remote: true}},
		},
		{
			name: "Success: a keepalive timeout wraps the ping timeout",
			err:  keepaliveErr(ctx, pingTimeoutErr(ctx, maxPongWindows, 100)),
			want: matches{
				is:   []error{ErrKeepAliveTimeout, ErrTimeout},
				not:  []error{ErrStreamReset, ErrConnectionWriteTimeout},
				ping: &PingTimeoutError{Windows: maxPongWindows, Bytes: 100},
			},
		},
		{
			name: "Success: a connection write timeout wraps the connection's error",
			err:  writeTimeoutErr(ctx, os.ErrDeadlineExceeded),
			want: matches{is: []error{ErrConnectionWriteTimeout, os.ErrDeadlineExceeded}, not: []error{ErrTimeout, ErrKeepAliveTimeout, ErrStreamReset}},
		},
		{
			name: "Success: a canceled OpenStream context keeps context.Canceled",
			err:  ctxErr(canceled),
			want: matches{is: []error{context.Canceled}, not: []error{ErrTimeout, context.DeadlineExceeded}},
		},
		{
			name: "Success: an expired OpenStream context keeps context.DeadlineExceeded",
			err:  ctxErr(expired),
			want: matches{is: []error{context.DeadlineExceeded}, not: []error{ErrTimeout, context.Canceled}},
		},
	}

	for _, test := range tests {
		if !classified(test.err) {
			t.Errorf("TestErrors(%s): got an unclassified error %v, want a known Category and Type", test.name, test.err)
		}
		for _, target := range test.want.is {
			if !errors.Is(test.err, target) {
				t.Errorf("TestErrors(%s): errors.Is(%v, %v) == false, want true", test.name, test.err, target)
			}
		}
		for _, target := range test.want.not {
			if errors.Is(test.err, target) {
				t.Errorf("TestErrors(%s): errors.Is(%v, %v) == true, want false", test.name, test.err, target)
			}
		}

		var got matches
		if se, ok := errors.AsType[*StreamError](test.err); ok {
			got.stream = se
		}
		if ge, ok := errors.AsType[*GoAwayError](test.err); ok {
			got.goAway = ge
		}
		if pe, ok := errors.AsType[*PingTimeoutError](test.err); ok {
			got.ping = pe
		}
		want := matches{stream: test.want.stream, goAway: test.want.goAway, ping: test.want.ping}
		if diff := pretty.Compare(want, got); diff != "" {
			t.Errorf("TestErrors(%s): structs found by errors.As: -want +got:\n%s", test.name, diff)
		}
	}
}

// TestDeadlineTimeout checks that a Read and a Write past their deadline return ErrTimeout as a net.Error: crypto/tls
// and net/http decide whether a connection is still usable with err.(net.Error).Timeout() and os.IsTimeout(err),
// neither of which unwraps, so the error returned must itself have Timeout() true.
func TestDeadlineTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		op   func(s *Stream) error
	}{
		{
			name: "Success: a Read past its deadline returns a timeout net.Error",
			op: func(s *Stream) error {
				if err := s.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
					return err
				}
				_, err := s.Read(make([]byte, 16))
				return err
			},
		},
		{
			name: "Success: a Write past its deadline returns a timeout net.Error",
			op: func(s *Stream) error {
				if err := s.SetWriteDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
					return err
				}
				// Nothing reads the peer: the write fills the stream's send window and parks until the deadline.
				_, err := s.Write(make([]byte, 2*initialStreamWindow))
				return err
			},
		},
	}
	for _, test := range tests {
		p := newPair(t, false, false)
		err := test.op(p.stream)
		if err == nil {
			t.Errorf("TestDeadlineTimeout(%s): got err == nil, want ErrTimeout", test.name)
			continue
		}
		ne, ok := err.(net.Error)
		if !ok || !ne.Timeout() {
			t.Errorf("TestDeadlineTimeout(%s): got err == %v (%T), want a net.Error with Timeout() true", test.name, err, err)
		}
		if !os.IsTimeout(err) {
			t.Errorf("TestDeadlineTimeout(%s): os.IsTimeout(%v) == false, want true", test.name, err)
		}
		if !errors.Is(err, ErrTimeout) || !classified(err) {
			t.Errorf("TestDeadlineTimeout(%s): got err == %v, want the classified ErrTimeout", test.name, err)
		}
	}
}

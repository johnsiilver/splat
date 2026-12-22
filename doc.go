// Package yamux is github.com/johnsiilver/splat: a stream multiplexer forked from claw's fork of
// github.com/libp2p/go-yamux/v5 v5.1.0.
//
// It started as goproc's vendored copy of claw's fork, taken from github.com/bearlytools/claw, directory
// languages/go/rpc/transport/internal/yamux, at claw commit 320d96545c708211ccff0e7d75b0b179e5f2b33b (from a working
// tree that was dirty for that directory, so not exactly the commit). This module does not depend on the claw module
// and does not import upstream yamux.
//
// Dual-licensed Apache-2.0 / BSD-3-Clause — see LICENSE and LICENSE-BSD in this directory. claw's changes from upstream
// (three-lane send queue, WriteVec, TryWriteFront, ReadOwned, CloseWithin, pooled frame buffers and others) are noted at
// their call sites.
//
// Changes made since the copy from claw:
//
//   - claw's packages the muxer needs are copied in as sub-packages of this module: buffers (from languages/go/buffers,
//     trimmed to Get/Bytes/Release/IsZero/Transfer/XXXSetBytes/XXXOwned and the default class table), pool
//     (languages/go/rpc/transport/internal/pool, whole, with its LICENSE files; since merged into buffers, see below),
//     pooled (languages/go/internal/pooled:
//     handle.go, poison.go and the no-poison variant without its build tag), copycount (languages/go/internal/copycount,
//     whole, still gated by the copycount build tag), transport (Vec from languages/go/rpc/transport/vec.go without its
//     interfaces, WriteVec, WriteBuffers and TakeHead, plus ErrClosed and CloseTimeout) and streamtest
//     (languages/go/rpc/transport/internal/streamtest, test helper).
//   - stream.go used claw's rpc/errors only for errors.Is; every package of the module now imports the errors
//     sub-package (see Errors below) in place of the standard errors package.
//   - Owners are sync.OwnerID instead of uint64 (Session.sendOwner, segmentedBuffer.owner and the copied pool
//     packages), because the gostdlib/base version this module uses types them.
//   - Session.Open and Session.OpenStream take a github.com/gostdlib/base/context Context, not a stdlib one.
//   - Config.LogOutput is removed. Session logs through context.Log of github.com/gostdlib/base/context (the session's
//     context, see Client and Server below) instead of a *log.Logger; each former logger.Printf("[ERR] ...") or
//     ("[WARN] ...") is now logger.Error or logger.Warn with the same message text (without the bracketed level).
//   - open_bench_test.go is new (muxed-stream vs plain Unix socket benchmarks).
//   - Stream.Read no longer parks the caller's slice for direct delivery: it is an ordinary net.Conn read, and nothing
//     writes into the slice after Read returns. Stream.ReadDirect is the direct-delivery path: it takes ownership of a
//     buffers.Buffer, so the receive loop can read a DATA frame straight into it, and hands it back under a new owner
//     (or, when the reader abandons a running fill, keeps it and releases it once the fill ends). Like Read it keeps no
//     message boundaries: it returns up to len(buf.Bytes()) bytes, which can include the next message's, so a caller
//     bounds it by cutting buf to the bytes the message has left.
//   - DATA frames of at most 1 KiB are coalesced into shared 4 KiB receive segments instead of taking a pooled buffer
//     each, so tiny frames cannot make the receiver hold far more memory than the window it granted.
//   - A window update that would overflow a stream's send window ends the session (ErrSendWindowOverflow), and the
//     receive-window error matches ErrRecvWindowExceeded.
//   - Config.MaxReceiveFrameSize (default 256 KiB) bounds a received DATA frame's payload; a larger frame, for any
//     stream, ends the session (ErrFrameTooLarge). The limit is not negotiated with the peer.
//   - The send queue's data lane has a byte budget (sendQueueBytes, 512 KiB) beside its 64-item cap, and a data item
//     parks behind every waiting one, so a newly active stream waits behind about 8 default-size frames, not 64.
//   - That byte budget adapts to the connection: the send loop measures the drain rate from its batch writes (bytes
//     over time spent inside the write calls, per 25 ms of write time, smoothed) and sets the budget to rate x 100 ms,
//     between one frame of MaxMessageSize and 512 KiB, so the lane holds about 100 ms of data on a slow link.
//   - A protocol violation by the peer (ErrInvalidVersion, ErrInvalidMsgType, ErrInvalidStreamID, ErrDuplicateStream,
//     ErrFrameTooLarge, ErrRecvWindowExceeded, ErrSendWindowOverflow) now reaches the peer as a protocol-error GoAway:
//     the session closes through the path CloseWithError uses, writing the GoAway straight to the connection after the
//     send loop stopped, where before it was queued and almost always dropped by the close. On a connection with
//     CloseWrite (TCP, Unix, TLS), that GoAway and CloseWithError's are followed by a write-side half-close and a
//     drain of the peer's bytes (at most goAwayDrainTime, 100 ms) before the close, so unread data does not make the
//     kernel reset the connection under the GoAway.
//   - Client and Server take a github.com/gostdlib/base/context Context as their first argument:
//     Client(ctx, conn, config, mm) and Server(ctx, conn, config, mm). It supplies the session's logger and
//     other context values for the session's whole life; the session keeps its values only (context.WithoutCancel), so
//     cancelling it does not close the session. ctx must be non-nil.
//   - The session's goroutines (its receive, send and RTT loops and the frame sends a stream defers) run on a sub-pool
//     of the default worker pool, worker.Default().Sub(ctx, "yamux"), made per session; a pool set on the passed
//     context (context.Pool) is not used.
//   - Concurrent Writes on one stream are safe, and each Write's bytes are contiguous on the stream: a Write cut into
//     several DATA frames holds the stream's send lock across all of them, as WriteVec does, so no frame of another
//     Write, WriteVec or front item of the stream lands between its chunks.
//   - Config.WriteCoalesceDelay is removed (nothing read it), and so is the ErrUnexpectedFlag sentinel (nothing returned
//     it).
//   - Every error VerifyConfig returns (and so Client and Server, for a bad Config) matches the new ErrInvalidConfig.
//     VerifyConfig also refuses a non-positive ConnectionWriteTimeout, a negative MeasureRTTInterval, and, while
//     EnableKeepAlive is set, a KeepAliveInterval below 10 ms. MaxIncomingStreams 0 stays valid: every SYN is reset.
//   - A stream the peer reset before it was accepted no longer holds an accept-backlog slot: a SYN that finds the backlog
//     full first sweeps such streams out (keeping the live ones in arrival order), so a SYN+RST flood cannot make the
//     session refuse a live stream. A backlog full of live streams still refuses the next SYN with an RST.
//   - A failed read of a DATA frame's bytes is no longer logged when it is the ordinary end of the connection or of the
//     session (the rule the header read already followed), so a normal close logs nothing.
//   - The pool sub-package is gone: send frames now come from buffers, which has one set of internals for both
//     directions. buffers keeps its name, its Buffer type and its API, with pool's internals: one size class per power
//     of two (2^0..2^31, so a buffer wastes at most half its array where claw's 4x class steps wasted up to three
//     quarters; a received 8 KiB DATA frame now takes an 8 KiB array, not 16 KiB), arrays made on first use, an array
//     over math.MaxInt32 bytes given to the GC on Release, and no channel buffer in front of any class pool (claw's
//     classes up to 64 KiB had a 100-slot channel, one lock that every Get and Release in the process shared). pool's
//     go-buffer-pool licence notices moved with its code: buffers/LICENSE-go-buffer-pool and
//     buffers/LICENSE-go-buffer-pool-BSD.
//   - Errors follow the github.com/gostdlib/base/errors methodology (see Errors below), an intentional break from
//     upstream's error types: the Error struct type is gone, the sentinels are errors.Error values (Category and Type)
//     or, for the three timeouts, an unexported net.Error type; *GoAwayError and *StreamError lost their Is methods and
//     ride inside an errors.Error; ErrSessionShutdown and ErrRemoteGoAway are no longer *GoAwayError values (errors.As
//     still finds one in them); a connection's own error reaches callers as a Transport error that wraps it; and
//     transport.ErrClosed is an errors.Error.
//
// # Errors
//
// Every error this module returns is an Error of the github.com/johnsiilver/splat/errors sub-package, which builds on
// github.com/gostdlib/base/errors: it carries a Category (Protocol, Timeout, Closed, Request, Resource, Transport,
// Internal) and a Type (InvalidVersion, FrameTooLarge, StreamReset, RemoteGoAway, InvalidConfig, ConnWrite, ...), and
// errors.Is matches two Errors whose Category and Type are equal. The exported sentinels (ErrStreamReset,
// ErrSessionShutdown, ErrInvalidConfig, ...) keep their names and are still matched with errors.Is, never ==: an error
// that carries detail (the numbers of a protocol violation, the refused config field, a reset or GoAway code, the
// connection's own error) is a separate Error with its sentinel's Category and Type, so errors.Is matches it to the
// sentinel. The detail structs come out with errors.As: *StreamError (the reset code), *GoAwayError (the GoAway code)
// and *PingTimeoutError (how long Ping waited). A GoAway also matches ErrStreamReset, as it resets every stream. A
// connection's own error (io.EOF mid-frame as io.ErrUnexpectedEOF, a *net.OpError) stays in the chain of the Transport
// error that wraps it. Read still returns io.EOF itself after the peer's FIN.
//
// The one exception is the timeouts: ErrTimeout, ErrConnectionWriteTimeout and ErrKeepAliveTimeout are an unexported
// pointer type that wraps their Error and adds Timeout() (true) and Temporary(). A Stream is a net.Conn, and code on top
// of one (crypto/tls, net/http, bufio users) asks err.(net.Error) or os.IsTimeout(err), which do not unwrap, whether a
// deadline passed; so a Read or Write past its deadline returns ErrTimeout itself.
//
// Every VerifyConfig error also wraps errors.ErrPermanent: retrying with the same Config cannot succeed.

package yamux

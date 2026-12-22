package yamux

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	gsync "github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/concurrency/worker"
	gcontext "github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/copycount"
	"github.com/johnsiilver/splat/errors"
	"github.com/johnsiilver/splat/transport"
)

// The MemoryManager allows management of memory allocations.
// Memory is allocated:
// 1. When opening / accepting a new stream. This uses the highest priority.
// 2. When trying to increase the stream receive window. This uses a lower priority.
// This is a subset of the libp2p's resource manager ResourceScopeSpan interface.
type MemoryManager interface {
	ReserveMemory(size int, prio uint8) error

	// ReleaseMemory explicitly releases memory previously reserved with ReserveMemory
	ReleaseMemory(size int)

	// Done ends the span and releases associated resources.
	Done()
}

type nullMemoryManagerImpl struct{}

func (n nullMemoryManagerImpl) ReserveMemory(size int, prio uint8) error { return nil }
func (n nullMemoryManagerImpl) ReleaseMemory(size int)                   {}
func (n nullMemoryManagerImpl) Done()                                    {}

var nullMemoryManager = &nullMemoryManagerImpl{}

// Session is used to wrap a reliable ordered connection and to
// multiplex it into multiple streams.
type Session struct {
	rtt int64 // to be accessed atomically, in nanoseconds

	// localGoAway indicates that we should stop
	// accepting futher connections. Must be first for alignment.
	localGoAway int32

	// remoteGoAway is set when the peer sent a normal GO_AWAY: it opens no new streams and refuses ours, but the
	// streams already open keep being served until they finish.
	remoteGoAway atomic.Bool

	// nextStreamID is the next stream we should
	// send. This depends if we are a client/server.
	nextStreamID uint32

	// config holds our configuration
	config *Config

	// ctx is the context the session was made with (Client, Server), detached from that context's cancellation and
	// deadline (gcontext.WithoutCancel) but keeping its values: the logger, the worker pool, attributes and tracing. Go
	// avoids keeping a context in a struct; this one is the accepted exception, as it carries values only and lives
	// exactly as long as the Session. Everything the session does on its own behalf (pool and buffer Get/Release, Vec
	// releases, the shutdown drain, the loops it submits) uses it.
	ctx gcontext.Context

	// logger is used for our logs: ctx's logger (goproc copy: was a *log.Logger writing to Config.LogOutput).
	logger gcontext.Logger

	// pool runs every goroutine the session starts: its receive, send and RTT loops and the sends Stream.handOff defers.
	// It is a sub-pool of the default worker pool (worker.Default().Sub, metrics under poolName), never a pool set on
	// the context passed to Client or Server. It is made per session, in newSession: worker.Default() is read when the
	// session starts, after a main that replaces the default pool (worker.Set, init.Service) has run, where a
	// package-level sub-pool built at init would stay on the default pool as it was at import. Sub creates only the
	// pool's metric instruments (no callbacks, nothing to unregister, and a MeterProvider returns the same instruments
	// for the same meter and names), so a session leaves nothing behind. The default pool has no limit and Sub inherits
	// its empty limit chain, so a loop that parks for the session's life holds no limited slot, and Submit refuses only
	// for a cancelled context, which ctx (WithoutCancel) never is.
	pool *worker.Pool

	// conn is the underlying connection
	conn net.Conn

	// reader is a buffered reader
	reader io.Reader

	// readBytes counts the bytes the receive loop read from conn, below the buffered reader (see ReadProgress).
	readBytes atomic.Uint64

	// recvScratch is the receive loop's scratch array: a DATA frame of at most coalesceMax bytes is read into it from
	// the connection, then copied into its stream's receive buffer under the buffer's lock (segmentedBuffer.Append). Only
	// the receive loop touches it.
	recvScratch [coalesceMax]byte

	newMemoryManager func() (MemoryManager, error)

	// pings is used to track inflight pings
	pingLock   gsync.Mutex
	pingID     uint32
	activePing *ping

	// streams maps a stream id to a stream, and inflight has an entry
	// for any outgoing stream that has not yet been established. Both are
	// protected by streamLock.
	numIncomingStreams uint32
	streams            map[uint32]*Stream
	inflight           map[uint32]struct{}
	streamLock         gsync.Mutex

	// synCh acts like a semaphore. It is sized to the AcceptBacklog which
	// is assumed to be symmetric between the client and server. This allows
	// the client to avoid exceeding the backlog and instead blocks the open.
	synCh chan struct{}

	// acceptCh is the accept backlog: it passes the streams the peer opened to AcceptStream, in arrival order. The
	// receive loop is its only producer. A stream the peer reset before it was accepted stays in it until AcceptStream
	// skips it or the receive loop sweeps it out (see enqueueAccept): backlogDead counts those, and backlogLive holds the
	// sweep's live streams while it re-queues them. Both are guarded by streamLock, as is each Stream's backlogged flag.
	acceptCh    chan *Stream
	backlogDead int
	backlogLive []*Stream

	// queue is the send queue: control, sparse and data lanes (see sendQueue). A copied frame (buffers.Buffer)
	// is owned by its sender until the send loop takes it over with takeQueued when it dequeues the item; a WriteVec
	// item carries its Vec. Items left in the queue when the session closes are released by the shutdown drain, after
	// the send loop exited (rule W1).
	queue *sendQueue

	direct *directWriter

	// writev is the connection's vectored writer, or nil when it has none: the send loop then copies the small parts of
	// a batch into stage, which has capacity stageCap only then, and writes each large frame, head or body on its own
	// (see writeStaged).
	writev vectorWriter
	stage  []byte
	// bufs is writeVectored's scratch array, and wv the slice header it hands the writer: a header that lives in the
	// Session costs no allocation per writev, where a local one passed by pointer escaped once per batch.
	bufs, wv net.Buffers

	// rate estimates the connection's drain rate from the send loop's batch writes and sets the data lane's byte budget
	// from it (see sendRate). Only the send loop touches it. adaptive is false when pinSendBudget was set at creation:
	// the budget then stays at sendQueueBytes.
	rate     sendRate
	adaptive bool

	// sendOwner is the owner of every frame buffer that the send loop holds: the frames it takes from the send queue, and the
	// ping and pong frames it makes. It comes from sync.NextOwner.
	sendOwner gsync.OwnerID

	// pingCh and pingCh are used to send pings and pongs
	pongCh, pingCh chan uint32

	// recvDoneCh is closed when recv() exits to avoid a race
	// between stream registration and stream shutdown
	recvDoneCh chan struct{}
	// recvErr is the error the receive loop ended with
	recvErr error

	// sendDoneCh is closed when send() exits to avoid a race
	// between returning from a Stream.Write and exiting from the send loop
	// (which may be reading a buffer on-load-from Stream.Write).
	sendDoneCh chan struct{}

	// client is true if we're the client and our stream IDs should be odd.
	client bool

	// shutdown is used to safely close a session
	shutdown     bool
	shutdownErr  error
	shutdownCh   chan struct{}
	shutdownLock gsync.Mutex

	// keepaliveTimer is the keepalive's timer (see keepalive), nil when keepalives are disabled or stopped. It ticks
	// every KeepAliveInterval/keepaliveTicks. keepaliveSeen is readBytes at the last tick and keepaliveQuiet counts the
	// consecutive ticks that saw no byte arrive. All are guarded by keepaliveLock.
	keepaliveLock   gsync.Mutex
	keepaliveTimer  *time.Timer
	keepaliveActive bool
	keepaliveSeen   uint64
	keepaliveQuiet  int

	// sendHook, when a test sets it, runs in sendMsg after the deadline pre-check and before the frame is queued, with
	// the frame's header. Nil outside tests.
	sendHook func(hdr header)

	// sendErrHook, when a test sets it, runs in send after the send loop ended with an error and before send takes
	// shutdownLock, so a test can let the receive loop reach its close first. Nil outside tests.
	sendErrHook func()

	// The log gates rate-limit the log sites a remote peer can trigger once per frame (see logGate): a ping reply
	// dropped on a full pong queue, a SYN refused past MaxIncomingStreams, past the accept backlog or for a memory
	// reservation, and an ACK for a stream that has no open in flight.
	logPingDrop   logGate
	logStreamCap  logGate
	logBacklog    logGate
	logReserve    logGate
	logNoInflight logGate
}

// poolName names the session's sub-pool of the default worker pool in its metrics (see Session.pool).
const poolName = "yamux"

// newSession is used to construct a new session. The session keeps a copy of config: changes the caller makes to it
// afterwards do not reach the session. It keeps ctx's values, without its cancellation or deadline, for its whole life
// (see Session.ctx).
func newSession(ctx gcontext.Context, config *Config, conn net.Conn, client bool, newMemoryManager func() (MemoryManager, error)) *Session {
	if newMemoryManager == nil {
		newMemoryManager = func() (MemoryManager, error) { return nullMemoryManager, nil }
	}
	cfg := *config
	config = &cfg
	ctx = gcontext.WithoutCancel(ctx)
	s := &Session{
		ctx:              ctx,
		logger:           gcontext.Log(ctx),
		pool:             worker.Default().Sub(ctx, poolName),
		config:           config,
		client:           client,
		conn:             conn,
		streams:          make(map[uint32]*Stream),
		inflight:         make(map[uint32]struct{}),
		synCh:            make(chan struct{}, config.AcceptBacklog),
		acceptCh:         make(chan *Stream, config.AcceptBacklog),
		queue:            newSendQueue(),
		writev:           vectorWriterFor(conn),
		rate:             newSendRate(int(config.MaxMessageSize), sendQueueBytes),
		adaptive:         !pinSendBudget.Load(),
		bufs:             make(net.Buffers, 0, 4*maxCoalesce),
		sendOwner:        gsync.NextOwner(),
		pongCh:           make(chan uint32, config.PingBacklog),
		pingCh:           make(chan uint32),
		recvDoneCh:       make(chan struct{}),
		sendDoneCh:       make(chan struct{}),
		shutdownCh:       make(chan struct{}),
		newMemoryManager: newMemoryManager,
	}
	if s.writev == nil {
		s.stage = make([]byte, 0, stageCap)
	}
	if config.DirectWrite {
		s.direct = directWriterFor(conn)
	}
	var reader io.Reader = &countReader{r: conn, n: &s.readBytes}
	if config.ReadBufSize > 0 {
		reader = bufio.NewReaderSize(reader, config.ReadBufSize)
	}
	s.reader = reader
	if client {
		s.nextStreamID = 1
	} else {
		s.nextStreamID = 2
	}
	if config.EnableKeepAlive {
		s.startKeepalive()
	}
	// The loops park for the session's life, so they go on the session's sub-pool of the default pool, which has no
	// limit, never a Limited one (see Session.pool).
	for _, loop := range []func(){s.recv, s.send, s.startMeasureRTT} {
		if !s.pool.Submit(ctx, loop) {
			panic("yamux: the default worker pool refused a session loop")
		}
	}
	return s
}

// IsClosed does a safe check to see if we have shutdown
func (s *Session) IsClosed() bool {
	select {
	case <-s.shutdownCh:
		return true
	default:
		return false
	}
}

// CloseChan returns a read-only channel which is closed as
// soon as the session is closed.
func (s *Session) CloseChan() <-chan struct{} {
	return s.shutdownCh
}

// NumStreams returns the number of currently open streams
func (s *Session) NumStreams() int {
	s.streamLock.Lock()
	num := len(s.streams)
	s.streamLock.Unlock()
	return num
}

// Open is used to create a new stream as a net.Conn
func (s *Session) Open(ctx gcontext.Context) (net.Conn, error) {
	conn, err := s.OpenStream(ctx)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// OpenStream is used to create a new stream
func (s *Session) OpenStream(ctx gcontext.Context) (*Stream, error) {
	if s.IsClosed() {
		return nil, s.shutdownErr
	}
	if s.remoteGoAway.Load() {
		return nil, ErrRemoteGoAway
	}

	// Block if we have too many inflight SYNs
	select {
	case s.synCh <- struct{}{}:
	case <-ctx.Done():
		return nil, ctxErr(ctx)
	case <-s.shutdownCh:
		return nil, s.shutdownErr
	}

	// Every error return from here until the stream is registered gives the backlog token back: after AcceptBacklog
	// such failures, OpenStream would otherwise block forever.
	span, err := s.newMemoryManager()
	if err != nil {
		s.releaseSYN()
		return nil, errors.E(s.ctx, errors.CatResource, errors.TypeMemoryReservation, fmt.Errorf("failed to create resource scope span: %w", err))
	}
	if err := span.ReserveMemory(initialStreamWindow, 255); err != nil {
		span.Done()
		s.releaseSYN()
		return nil, errors.E(s.ctx, errors.CatResource, errors.TypeMemoryReservation, fmt.Errorf("memory reservation refused: %w", err))
	}

GET_ID:
	// Get an ID, and check for stream exhaustion
	id := atomic.LoadUint32(&s.nextStreamID)
	if id >= math.MaxUint32-1 {
		span.Done()
		s.releaseSYN()
		return nil, ErrStreamsExhausted
	}
	if !atomic.CompareAndSwapUint32(&s.nextStreamID, id, id+2) {
		goto GET_ID
	}

	// Register the stream
	stream := newStream(s, id, streamInit, initialStreamWindow, span)
	s.streamLock.Lock()
	s.streams[id] = stream
	s.inflight[id] = struct{}{}
	s.streamLock.Unlock()

	// Send the window update to create. Its SYN rides the sparse lane and is never parked, but sendMsg refuses it when
	// ctx ended or the session closed first: the stream then leaves the maps (closeStream gives the SYN credit back
	// and ends the span), or it would stay registered, and its credit held, until the session closed.
	if err := stream.sendWindowUpdate(ctx.Done()); err != nil {
		s.closeStream(id)
		return nil, err
	}
	return stream, nil
}

// ctxErr returns OpenStream's error for a ctx that ended before the stream could be opened: Category CatTimeout and
// Type TypeDeadline when its deadline passed, else CatRequest and TypeCanceled. ctx.Err() stays in the chain, so
// errors.Is(err, context.DeadlineExceeded) and errors.Is(err, context.Canceled) still hold.
func ctxErr(ctx gcontext.Context) error {
	err := ctx.Err()
	if errors.Is(err, gcontext.DeadlineExceeded) {
		return errors.E(ctx, errors.CatTimeout, errors.TypeDeadline, err, errors.WithCallNum(3))
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err, errors.WithCallNum(3))
}

// Accept is used to block until the next available stream
// is ready to be accepted.
func (s *Session) Accept() (net.Conn, error) {
	conn, err := s.AcceptStream()
	if err != nil {
		return nil, err
	}
	return conn, err
}

// AcceptStream is used to block until the next available stream
// is ready to be accepted. A stream that is already finished when it is dequeued (the peer sent SYN then RST, the rapid
// reset pattern) is skipped: the session already removed it, and handing it out would only make the application start
// work for a dead stream. Such a stream never costs a live one its backlog slot: a SYN that finds the backlog full
// first sweeps the reset streams out of it (see enqueueAccept). A stream that only received FIN is still returned, as
// its data may be buffered.
func (s *Session) AcceptStream() (*Stream, error) {
	for {
		select {
		case stream := <-s.acceptCh:
			// A stream deleted while it waited in the backlog was counted in backlogDead (deleteStream).
			s.streamLock.Lock()
			dead := !stream.backlogged
			switch {
			case dead:
				s.backlogDead--
			default:
				stream.backlogged = false
			}
			s.streamLock.Unlock()
			if dead || stream.finished() {
				continue
			}
			if err := stream.sendWindowUpdate(nil); err != nil {
				// don't return accept errors.
				s.logger.Warn(fmt.Sprintf("error sending window update before accepting: %s", err))
				continue
			}
			return stream, nil
		case <-s.shutdownCh:
			return nil, s.shutdownErr
		}
	}
}

// Close is used to close the session and all streams. It doesn't send a GoAway before closing the connection, and it
// does not half-close or drain the connection: it adds no wait to the close beyond waiting for the session's loops to
// end (the send loop finishes a write in progress, at most ConnectionWriteTimeout).
func (s *Session) Close() error {
	return s.close(ErrSessionShutdown, false, goAwayNormal)
}

// CloseWithError is used to close the session and all streams after sending a GoAway message with errCode.
//
// It waits for the send loop to finish a write in progress (at most ConnectionWriteTimeout), then writes the GoAway
// straight to the connection, waiting at most goAwayWaitTime (100 ms). When the connection has a write-side half-close
// (a CloseWrite() error method, as *net.TCPConn, *net.UnixConn and *tls.Conn have), it then half-closes the
// connection and keeps reading, and discarding, what the peer still sends until the peer's EOF or goAwayDrainTime
// (100 ms) passes, and only then closes the connection: on TCP, closing a socket with unread inbound data sends an RST,
// which can destroy the GoAway before the peer reads it. So the GoAway adds at most goAwayWaitTime + goAwayDrainTime
// (200 ms) to the close. A code of goAwayNormal (0) sends nothing and closes as Close does.
//
// The GoAway may still be lost depending on the semantics of the underlying net.Conn: a connection without CloseWrite
// is closed right after the write, and a peer that keeps sending past goAwayDrainTime can still be reset.
func (s *Session) CloseWithError(errCode uint32) error {
	return s.close(goAwayErr(s.ctx, errCode, false), true, errCode)
}

// close shuts the session down once; a later call returns nil at once. shutdownErr becomes the session's error unless
// the send loop already recorded one. With sendGoAway and an errCode other than goAwayNormal it sends a final GoAway
// (finalGoAway): CloseWithError and recv, for a protocol violation by the peer, are its two callers that do.
//
// Order: mark the session shut down, close shutdownCh and the send queue (the send loop stops at its next turn, and
// what is still queued is never written), stop the keepalive; for the GoAway, wait for the send loop to exit and call
// finalGoAway; close the connection; wait for the send loop, release what is left in the queue, wait for the receive
// loop; reset the streams. It holds shutdownLock throughout, which the send loop's error path (send) also takes: both
// loops close their done channel before they take the lock or call close, so the waits here never wait on a goroutine
// blocked on that lock.
func (s *Session) close(shutdownErr error, sendGoAway bool, errCode uint32) error {
	s.shutdownLock.Lock()
	defer s.shutdownLock.Unlock()

	if s.shutdown {
		return nil
	}
	s.shutdown = true
	if s.shutdownErr == nil {
		s.shutdownErr = shutdownErr
	}
	close(s.shutdownCh)
	s.queue.close()
	s.stopKeepalive()

	// Only send GoAway if we have an error code.
	if sendGoAway && errCode != goAwayNormal {
		// The current frame must be written completely before the GoAway: wait for the send loop, which finishes a
		// write in progress (at most ConnectionWriteTimeout) and then sees shutdownCh.
		<-s.sendDoneCh
		s.finalGoAway(errCode)
	}

	s.conn.Close()
	<-s.sendDoneCh
	if d := s.direct; d != nil {
		d.mu.Lock()
		d.discardTail(s)
		d.mu.Unlock()
	}
	// The send loop has exited: everything left in the queue, and every refused marker on the drain list, is
	// released here exactly once (plan R2-02).
	s.queue.drainAll(s.ctx)
	<-s.recvDoneCh

	resetErr := sessionResetErr(s.ctx, shutdownErr)
	s.streamLock.Lock()
	defer s.streamLock.Unlock()
	for id, stream := range s.streams {
		stream.forceClose(resetErr)
		delete(s.streams, id)
		stream.memorySpan.Done()
	}
	return nil
}

// closeWriter is a connection with a write-side half-close: *net.TCPConn, *net.UnixConn and *tls.Conn have one.
type closeWriter interface {
	CloseWrite() error
}

// finalGoAway writes a GoAway with code straight to the connection, waiting at most goAwayWaitTime; close calls it with
// shutdownLock held, after the send loop exited, so nothing else writes. A connection without SetWriteDeadline support
// gets no GoAway, as the write could block forever. A partially written direct frame shares the GoAway's write deadline
// and must finish first so the GoAway starts at a frame boundary.
//
// When the write succeeded and the connection has a write-side half-close (closeWriter), it half-closes the connection,
// so the peer reads the GoAway and then EOF, and keeps reading what the peer still sends until EOF, an error, or
// goAwayDrainTime passes (a read deadline bounds it): closing a TCP socket with unread inbound data sends an RST, which
// can destroy the GoAway in flight. Only one goroutine reads the connection at a time:
//   - The receive loop has exited (a protocol violation it detected, or it ended on its own): finalGoAway reads and
//     discards into recvScratch, which only the receive loop otherwise touches.
//   - The receive loop is still reading (CloseWithError): finalGoAway only sets the read deadline and waits for the
//     loop to end. The loop keeps handling frames as it does in any close, which is harmless once shutdown began, and
//     ends at the peer's EOF, a read error, or the deadline.
//
// A connection without CloseWrite, or whose SetReadDeadline fails, is closed right after the write, as before.
func (s *Session) finalGoAway(code uint32) {
	ga := s.goAway(code)
	if err := s.conn.SetWriteDeadline(time.Now().Add(goAwayWaitTime)); err != nil {
		return
	}
	if d := s.direct; d != nil {
		d.mu.Lock()
		err := d.err
		if err == nil && !d.tail.IsZero() {
			err = s.writeDirectTail()
		}
		d.mu.Unlock()
		if err != nil {
			return // The connection is closing and cannot carry a complete GoAway.
		}
	}
	_, err := s.conn.Write(ga[:]) // there's nothing we can do on error here
	s.conn.SetWriteDeadline(time.Time{})
	if err != nil {
		return
	}
	cw, ok := s.conn.(closeWriter)
	if !ok {
		return
	}
	if err := cw.CloseWrite(); err != nil {
		return
	}
	if err := s.conn.SetReadDeadline(time.Now().Add(goAwayDrainTime)); err != nil {
		return
	}
	select {
	case <-s.recvDoneCh:
		for {
			if _, err := s.conn.Read(s.recvScratch[:]); err != nil {
				return
			}
		}
	default:
		<-s.recvDoneCh
	}
}

// GoAway can be used to prevent accepting further
// connections. It does not close the underlying conn.
func (s *Session) GoAway() error {
	return s.sendMsg(s.goAway(goAwayNormal), nil, nil, true)
}

// goAway is used to send a goAway message
func (s *Session) goAway(reason uint32) header {
	atomic.SwapInt32(&s.localGoAway, 1)
	hdr := encode(typeGoAway, 0, 0, reason)
	return hdr
}

func (s *Session) measureRTT() {
	rtt, extended, err := s.ping()
	// A pong that needed more than one window measured the queue ahead of it, not the round trip (see
	// maxPongWindows): it is not a sample. A first measurement that is extended leaves the RTT 0, and the window
	// auto-tune off, until a pong comes in time.
	if err != nil || extended {
		return
	}
	if !atomic.CompareAndSwapInt64(&s.rtt, 0, rtt.Nanoseconds()) {
		prev := atomic.LoadInt64(&s.rtt)
		smoothedRTT := prev/2 + rtt.Nanoseconds()/2
		atomic.StoreInt64(&s.rtt, smoothedRTT)
	}
}

func (s *Session) startMeasureRTT() {
	s.measureRTT()
	t := time.NewTicker(s.config.MeasureRTTInterval)
	defer t.Stop()
	for {
		select {
		case <-s.CloseChan():
			return
		case <-t.C:
			s.measureRTT()
		}
	}
}

// 0 if we don't yet have a measurement
func (s *Session) RTT() time.Duration {
	return time.Duration(atomic.LoadInt64(&s.rtt))
}

// ReadProgress reports how many bytes the session has read from its connection: the decoded yamux byte stream, after
// TLS, websocket or SSH framing (their control records and frames never count). The count only grows; a keepalive
// compares two readings to learn whether bytes arrived in between (transport.ReadProgress).
func (s *Session) ReadProgress() uint64 {
	return s.readBytes.Load()
}

// countReader counts the bytes its reader returns. The session's receive loop is its only reader; Add rather than a
// local count keeps the count right if that ever changes.
type countReader struct {
	r io.Reader
	n *atomic.Uint64
}

func (c *countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.n.Add(uint64(n))
	}
	return n, err
}

// Ping is used to measure the RTT response time. It waits for the pong one window (ConnectionWriteTimeout) at a time:
// a window in which the session read no byte ends the wait with a *PingTimeoutError, and so does the end of window
// maxPongWindows. So while the peer keeps sending, Ping can block for up to maxPongWindows windows (90 s by default),
// not one.
func (s *Session) Ping() (time.Duration, error) {
	dur, _, err := s.ping()
	return dur, err
}

// ping is Ping that also reports whether the pong needed more than one window (extended). Every caller that joins
// an active ping shares its verdict: the keepalive, the RTT measurement and a user Ping see one outcome.
func (s *Session) ping() (dur time.Duration, extended bool, err error) {
	// Prepare a ping.
	s.pingLock.Lock()
	// If there's an active ping, jump on the bandwagon.
	if activePing := s.activePing; activePing != nil {
		s.pingLock.Unlock()
		if s.config.pingJoined != nil {
			s.config.pingJoined()
		}
		return activePing.wait()
	}

	// Ok, our job to send the ping.
	activePing := newPing(s.pingID)
	s.pingID++
	s.activePing = activePing
	s.pingLock.Unlock()

	defer func() {
		// complete ping promise
		activePing.finish(dur, extended, err)

		// Unset it.
		s.pingLock.Lock()
		s.activePing = nil
		s.pingLock.Unlock()
	}()

	// Send the ping request, waiting at most one connection write timeout
	// to flush it.
	timer := time.NewTimer(s.config.ConnectionWriteTimeout)
	defer timer.Stop()
	select {
	case s.pingCh <- activePing.id:
	case <-timer.C:
		return 0, false, ErrTimeout
	case <-s.shutdownCh:
		return 0, false, s.shutdownErr
	}

	// The "time" starts once we've actually sent the ping. Otherwise, we'll
	// measure the time it takes to flush the queue as well.
	start := time.Now()
	// Bytes that arrive while the ping is handed over are not credited (conservative).
	sent := s.ReadProgress()
	p := sent
	for windows := 1; ; windows++ {
		select {
		case <-activePing.pingResponse:
			return time.Since(start), windows > 1, nil
		case <-s.window(timer):
		case <-s.shutdownCh:
			return 0, false, s.shutdownErr
		}
		q := s.ReadProgress()
		if q == p || windows >= maxPongWindows {
			return 0, false, pingTimeoutErr(s.ctx, windows, q-sent)
		}
		p = q
	}
}

// window arms one pong-wait window on timer and returns the channel that ends it (the test hook's, when set).
func (s *Session) window(timer *time.Timer) <-chan time.Time {
	if s.config.pongWindow != nil {
		return s.config.pongWindow()
	}
	timer.Reset(s.config.ConnectionWriteTimeout)
	return timer.C
}

// keepaliveTicks is how many timer ticks a keepalive interval is cut into. The receive loop does no keepalive work per
// frame: each tick compares readBytes with the value the last tick saw, and the session pings once keepaliveTicks ticks
// in a row saw no byte arrive. Activity is only noticed at a tick, so an idle peer is pinged between KeepAliveInterval
// and KeepAliveInterval * (1 + 1/keepaliveTicks) after the last byte arrived, never earlier than one interval.
const keepaliveTicks = 4

// startKeepalive starts the keepalive process.
func (s *Session) startKeepalive() {
	s.keepaliveLock.Lock()
	defer s.keepaliveLock.Unlock()
	s.keepaliveSeen = s.readBytes.Load()
	s.keepaliveTimer = time.AfterFunc(s.config.KeepAliveInterval/keepaliveTicks, s.keepalive)
}

// keepalive runs at each keepalive tick. While bytes arrive it only re-arms the timer; after keepaliveTicks quiet ticks
// it pings, and closes the session when the ping fails. There's no reason to ping a peer that is sending: worse, its
// pong might get stuck behind the data it sends.
func (s *Session) keepalive() {
	tick := s.config.KeepAliveInterval / keepaliveTicks
	s.keepaliveLock.Lock()
	if s.keepaliveTimer == nil || s.keepaliveActive {
		// keepalives have been stopped or a keepalive is active.
		s.keepaliveLock.Unlock()
		return
	}
	read := s.readBytes.Load()
	switch read {
	case s.keepaliveSeen:
		s.keepaliveQuiet++
	default:
		s.keepaliveSeen = read
		s.keepaliveQuiet = 0
	}
	if s.keepaliveQuiet < keepaliveTicks {
		s.keepaliveTimer.Reset(tick)
		s.keepaliveLock.Unlock()
		return
	}
	s.keepaliveActive = true
	s.keepaliveLock.Unlock()

	_, err := s.Ping()

	s.keepaliveLock.Lock()
	s.keepaliveActive = false
	s.keepaliveSeen = s.readBytes.Load()
	s.keepaliveQuiet = 0
	if s.keepaliveTimer != nil {
		s.keepaliveTimer.Reset(tick)
	}
	s.keepaliveLock.Unlock()

	if err == nil {
		return
	}
	// A session closed while the ping was in flight (Close, the peer's GoAway, a failed write) made Ping return the
	// close's error: that is the ordinary end of the session, not a keepalive failure, and the close already ran.
	if s.IsClosed() {
		return
	}
	s.logger.Error(fmt.Sprintf("yamux: keepalive failed: %v", err))
	s.close(keepaliveErr(s.ctx, err), false, 0)
}

// stopKeepalive stops the keepalive process.
func (s *Session) stopKeepalive() {
	s.keepaliveLock.Lock()
	defer s.keepaliveLock.Unlock()
	if s.keepaliveTimer != nil {
		s.keepaliveTimer.Stop()
		s.keepaliveTimer = nil
	}
}

// send sends the header and body.
// If waitForShutDown is true, it will wait for shutdown to complete even if the send loop has exited. This
// ensures accurate error reporting. waitForShutDown should be true for callers other than the recvLoop.
// The recvLoop should set waitForShutdown to false to avoid a deadlock.
// For details see: https://github.com/libp2p/go-yamux/issues/129
// and the test `TestSessionCloseDeadlock`
func (s *Session) sendMsg(hdr header, body []byte, deadline <-chan struct{}, waitForShutDown bool) error {
	return s.sendFrame(nil, hdr, body, len(body) == 0, false, deadline, waitForShutDown)
}

// sendFrame is sendMsg for a frame of the stream whose flow state is f (nil for a session frame). small marks a whole
// small message (see sendItem.small).
func (s *Session) sendFrame(f *flow, hdr header, body []byte, small, end bool, deadline <-chan struct{}, waitForShutDown bool) error {
	select {
	case <-s.shutdownCh:
		return s.shutdownErr
	default:
	}

	select {
	case <-deadline:
		return ErrTimeout
	default:
	}

	if s.sendHook != nil {
		s.sendHook(hdr)
	}

	// Copy the frame so it can also be queued. Each frame has its own owner until the send loop takes it over.
	ctx := s.ctx
	buf := buffers.Get(ctx, gsync.NextOwner(), headerSize+len(body))
	b := buf.Bytes()
	copy(b[:headerSize], hdr[:])
	copycount.Copy(copycount.YamuxSend, copy(b[headerSize:], body))

	it := sendItem{hdr: hdr, frame: buf, wire: headerSize + len(body), flow: f, small: small, end: end, syn: isSYN(f, hdr, len(body))}
	if s.direct != nil {
		if handled, err := s.tryDirect(&it, deadline); handled {
			it.frame.Release(ctx)
			return err
		}
	}
	if err := s.enqueue(it, len(body) == 0 && isCtrl(hdr), deadline, waitForShutDown); err != nil {
		buf.Release(ctx)
		return err
	}
	return nil
}

// enqueue queues it in its lane (the control lane when ctrl, see isCtrl), waiting for room until deadline passes or
// the session ends. On an error nothing was queued and the caller still owns it. waitForShutDown is sendMsg's: see
// there. A sender that waits is served in arrival order: the slot take frees goes to the longest waiting sender of the
// lane, never to a sender that arrives later.
func (s *Session) enqueue(it sendItem, ctrl bool, deadline <-chan struct{}, waitForShutDown bool) error {
	// A closed queue refuses under its lock, so nothing is queued after the shutdown drain (plan R1-07). An item
	// queued after the send loop ended but before the queue closed is released by that drain.
	res, w := s.queue.put(s.ctx, it, ctrl)
	switch res {
	case putQueued:
		return nil
	case putClosed:
		return s.shutdownErr
	}
	err := s.park(w, deadline, waitForShutDown)
	waiters.Put(s.ctx, w)
	return err
}

// park waits until the queue takes or refuses the item parked in w, deadline passes or the session ends. On every
// return w is idle: off its wait list with no token pending. It returns nil only when the item is queued.
func (s *Session) park(w *waiter, deadline <-chan struct{}, waitForShutDown bool) error {
	var err error
	select {
	case <-w.ready:
		// res was set before the token was sent, under the queue's lock: the receive orders this read after it.
		if w.res == putQueued {
			return nil
		}
		return s.shutdownErr
	case <-s.shutdownCh:
		err = s.shutdownErr
	case <-s.sendDoneCh:
		// The queue is full and nothing will empty it.
		err = errSendLoopDone
	case <-deadline:
		err = ErrTimeout
	}
	// take may have handed w a slot, or close refused it, since the select fired: cancel decides under the lock who
	// owns the item, and a hand-off that raced the deadline counts as queued.
	switch s.queue.cancel(w) {
	case putQueued:
		<-w.ready
		return nil
	case putClosed:
		<-w.ready
		return s.shutdownErr
	}
	if errors.Is(err, errSendLoopDone) && waitForShutDown {
		<-s.shutdownCh
		return s.shutdownErr
	}
	return err
}

// tryQueue queues the header-only frame hdr if its lane of the send queue has room now; it never waits. It reports
// false when the lane is full. On a session that is shutting down, or whose send loop has ended, it reports true and
// queues nothing, as sendMsg would fail: there is nothing to wait for.
func (s *Session) tryQueue(f *flow, hdr header) bool {
	select {
	case <-s.shutdownCh:
		return true
	case <-s.sendDoneCh:
		return true
	default:
	}
	ctx := s.ctx
	buf := buffers.Get(ctx, gsync.NextOwner(), headerSize)
	copy(buf.Bytes(), hdr[:])
	switch s.queue.tryPut(sendItem{hdr: hdr, frame: buf, wire: headerSize, flow: f, small: true, syn: isSYN(f, hdr, 0)}, isCtrl(hdr)) {
	case putQueued:
		return true
	case putClosed:
		buf.Release(ctx)
		return true
	}
	buf.Release(ctx)
	return false
}

// takeQueued takes over a frame that the send loop dequeued from the send queue: the frame moves to s.sendOwner, so the
// sender's handle, and every copy of it, panics on use.
func (s *Session) takeQueued(b buffers.Buffer) buffers.Buffer {
	return b.Transfer(s.sendOwner)
}

// controlItem returns the send item of a header-only session frame (a ping or a pong), its frame owned by s.sendOwner.
func (s *Session) controlItem(ctx gcontext.Context, msgType uint8, flags uint16, pingID uint32) sendItem {
	buf := buffers.Get(ctx, s.sendOwner, headerSize)
	hdr := encode(msgType, flags, 0, pingID)
	copy(buf.Bytes(), hdr[:])
	return sendItem{hdr: hdr, frame: buf, wire: headerSize}
}

// send is a long running goroutine that sends data
func (s *Session) send() {
	if err := s.sendLoop(); err != nil {
		if s.sendErrHook != nil {
			s.sendErrHook()
		}
		// If we are shutting down because remote closed the connection, prefer the recvLoop error
		// over the sendLoop error. The receive loop might have error code received in a GoAway frame,
		// which was received just before the TCP RST that closed the sendLoop.
		//
		// If we are closing because of an write error, we use the error from the sendLoop and not the recvLoop.
		// We hold the shutdownLock, close the connection, and wait for the receive loop to finish and
		// use the sendLoop error. Holding the shutdownLock ensures that the recvLoop doesn't trigger connection close
		// but the sendLoop does.
		s.shutdownLock.Lock()
		if s.shutdownErr == nil {
			s.conn.Close()
			<-s.recvDoneCh
			var goAway *GoAwayError
			if errors.As(s.recvErr, &goAway) {
				err = s.recvErr
			}
			s.shutdownErr = err
		}
		s.shutdownLock.Unlock()
		s.close(err, false, 0)
	}
}

// sendLoop writes queued items to the connection until the session shuts down or a write fails. It takes up to
// maxCoalesce queued items at a time (at most maxBatchBytes, see take) and writes them with one writev where the
// connection has it (the staging path otherwise), then releases every item it wrote: owners after their bytes reached
// conn.Write, completions fired, also when the write failed (rule W1). Items still queued when it returns are released
// by the shutdown drain. Around each batch write it reads the clock twice (the first reading also serves the write
// deadline) and feeds the batch's wire bytes and the time spent writing to s.rate, which moves the data lane's byte
// budget when a window closes; a failed write feeds nothing. A panic in it is not recovered: it ends the process.
func (s *Session) sendLoop() error {
	defer close(s.sendDoneCh)

	// Extend the write deadline if we've passed the halfway point. This can
	// be expensive so this ensures we only have to do this once every
	// ConnectionWriteTimeout/2 (usually 5s).
	var lastWriteDeadline time.Time
	extendWriteDeadline := func(now time.Time) error {
		// If over half of the deadline has elapsed, extend it.
		if now.Add(s.config.ConnectionWriteTimeout / 2).After(lastWriteDeadline) {
			lastWriteDeadline = now.Add(s.config.ConnectionWriteTimeout)
			return s.conn.SetWriteDeadline(lastWriteDeadline)
		}
		return nil
	}

	ctx := s.ctx
	batch := make([]sendItem, maxCoalesce)
	release := func(n int) {
		for i := range n {
			batch[i].release(ctx)
		}
	}
	d := s.direct
	n := 0
	for {
		d.lock()
		// yield after processing the last message, if we've shutdown.
		if s.IsClosed() {
			d.unlock()
			release(n)
			return nil
		}
		if d != nil {
			if d.err == nil && !d.tail.IsZero() {
				if err := extendWriteDeadline(time.Now()); err != nil {
					d.err = classify(ctx, errors.TypeConnWrite, err)
				} else {
					d.err = s.writeDirectTail()
				}
			}
			if d.err != nil {
				err := d.err
				d.unlock()
				release(n)
				return err
			}
		}
		if n == 0 {
			// Make sure to send any pings & pongs first so they don't get stuck behind writes.
			select {
			case pingID := <-s.pingCh:
				batch[n] = s.controlItem(ctx, typePing, flagSYN, pingID)
				n++
			case pingID := <-s.pongCh:
				batch[n] = s.controlItem(ctx, typePing, flagACK, pingID)
				n++
			default:
			}
			n += s.takeItems(batch[n:])
		}
		if n == 0 {
			d.unlock()
			select {
			case <-s.queue.notify:
				continue
			case pingID := <-s.pingCh:
				batch[0] = s.controlItem(ctx, typePing, flagSYN, pingID)
			case pingID := <-s.pongCh:
				batch[0] = s.controlItem(ctx, typePing, flagACK, pingID)
			case <-s.shutdownCh:
				continue
			}
			n = 1
			continue
		}

		start := time.Now()
		if err := extendWriteDeadline(start); err != nil {
			if d != nil {
				d.err = err
			}
			d.unlock()
			release(n)
			return classify(ctx, errors.TypeConnWrite, err)
		}

		wire := 0
		for i := range n {
			wire += batch[i].wire
		}
		var err error
		if s.writev != nil {
			err = s.writeVectored(batch[:n])
		} else {
			err = s.writeStaged(batch[:n])
		}
		busy := time.Since(start)
		if d != nil {
			d.err = err
		}
		d.unlock()
		release(n)
		n = 0

		if err != nil {
			return s.connWriteErr(err)
		}
		if !s.adaptive {
			continue
		}
		if budget, ok := s.rate.update(wire, busy); ok {
			s.queue.setLimit(budget)
		}
	}
}

func (s *Session) connWriteErr(err error) error {
	if os.IsTimeout(err) {
		return writeTimeoutErr(s.ctx, err)
	}
	return classify(s.ctx, errors.TypeConnWrite, err)
}

// takeItems moves queued items into dst and takes over their copied frames (takeQueued).
func (s *Session) takeItems(dst []sendItem) int {
	n := s.queue.take(dst)
	for i := range n {
		if !dst[i].frame.IsZero() {
			dst[i].frame = s.takeQueued(dst[i].frame)
		}
	}
	return n
}

// writeVectored writes items with one writev.
func (s *Session) writeVectored(items []sendItem) error {
	bufs := s.bufs[:0]
	for i := range items {
		it := &items[i]
		switch {
		case it.marker:
		case !it.frame.IsZero():
			bufs = append(bufs, it.frame.Bytes())
		default:
			bufs = append(bufs, it.hdr[:])
			for _, part := range [3][]byte{it.head, it.body, it.pad} {
				if len(part) > 0 {
					bufs = append(bufs, part)
				}
			}
		}
	}
	if len(bufs) == 0 {
		return nil
	}
	// WriteTo consumes its receiver: hand it s.wv, and keep the backing array in s.bufs for the next batch.
	s.wv = bufs
	_, err := s.writev.WriteBuffers(&s.wv)
	s.wv = nil
	clear(bufs)
	s.bufs = bufs[:0]
	return err
}

// writeStaged writes items to a connection without writev (tls.Conn: one record per Write). Headers, pads, and every
// copied frame, head or body of at most stageBody bytes are copied into the staging buffer, so a batch of small
// messages goes out in as few Writes (TLS records) as stageCap allows; a frame, head or body larger than stageBody is
// written on its own, after the staged bytes before it, and is not copied. The stage is flushed before a part would
// take it past stageCap, so it never outgrows the capacity newSession gave it. Whatever is staged when the batch ends
// is written last.
func (s *Session) writeStaged(items []sendItem) error {
	stage := s.stage[:0]
	defer func() { s.stage = stage[:0] }()
	flush := func() error {
		if len(stage) == 0 {
			return nil
		}
		_, err := s.conn.Write(stage)
		stage = stage[:0]
		return err
	}
	// put stages b, flushing first when b would take the stage past stageCap.
	put := func(b []byte) error {
		if len(stage)+len(b) > stageCap {
			if err := flush(); err != nil {
				return err
			}
		}
		stage = append(stage, b...)
		return nil
	}
	// part stages b when it is at most limit bytes, else writes it on its own after the staged bytes.
	part := func(b []byte, limit int) error {
		if len(b) <= limit {
			return put(b)
		}
		if err := flush(); err != nil {
			return err
		}
		_, err := s.conn.Write(b)
		return err
	}
	for i := range items {
		it := &items[i]
		switch {
		case it.marker:
		case !it.frame.IsZero():
			if err := part(it.frame.Bytes(), stageBody); err != nil {
				return err
			}
		default:
			for _, p := range [4][]byte{it.hdr[:], it.head, it.body, it.pad} {
				if err := part(p, stageBody); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}

// recv is a long running goroutine that accepts new data. When the receive loop ends with a protocol violation by the
// peer (isProtocolErr), the session closes through close's final GoAway: a protocol-error GoAway is written straight
// to the connection after the send loop stopped and before the connection is closed. The violation itself stays the
// session's error. Any other error (a connection failure, io.EOF, a remote GoAway) closes without a GoAway. recvLoop
// has closed recvDoneCh before close runs, so close's wait for the receive loop does not wait on this goroutine.
//
// errSendLoopDone never becomes the session's error: it is internal, and it only says that the send loop ended (park,
// for a send of the receive loop's own that found its lane full), so the real cause is the send loop's. recv leaves the
// close to that cause and waits for it on shutdownCh, without calling close and without holding any lock. The send
// loop closed sendDoneCh before park saw it, and it ended one of two ways:
//   - with nil, because shutdownCh was already closed: a close is under way (or done), and it closes the session;
//   - with an error: send takes shutdownLock and, while no close ran yet, closes the connection, waits for recvDoneCh,
//     records its error (or the peer's GoAway, recvErr) as shutdownErr and calls close, which closes shutdownCh.
//     recvDoneCh is already closed (recvLoop's defer runs before recv gets here), so send's wait under shutdownLock
//     does not wait on this goroutine, and this goroutine holds nothing send waits for: no deadlock either way.
//
// So the wait always ends, and shutdownErr is the send loop's write error, never the sentinel, whichever goroutine
// would have reached shutdownLock first.
func (s *Session) recv() {
	err := s.recvLoop()
	switch {
	case err == nil:
	case errors.Is(err, errSendLoopDone):
		<-s.shutdownCh
	case isProtocolErr(err):
		s.close(err, true, goAwayProtoErr)
	default:
		s.close(err, false, 0)
	}
}

// Ensure that the index of the handler (typeData/typeWindowUpdate/etc) matches the message type
var (
	handlers = []func(*Session, header) error{
		typeData:         (*Session).handleStreamMessage,
		typeWindowUpdate: (*Session).handleStreamMessage,
		typePing:         (*Session).handlePing,
		typeGoAway:       (*Session).handleGoAway,
	}
)

// recvLoop continues to receive data until a fatal error is encountered. A panic in it is not recovered: it ends the
// process.
func (s *Session) recvLoop() (err error) {
	defer func() {
		// A connection's own error (io.EOF, io.ErrUnexpectedEOF, a *net.OpError) becomes a Transport error here, once,
		// keeping it in the chain; the package's own errors pass unchanged.
		err = classify(s.ctx, errors.TypeConnRead, err)
		s.recvErr = err
		close(s.recvDoneCh)
	}()
	var hdr header
	for {
		// fmt.Printf("ReadFull from %#v\n", s.reader)
		// Read the header
		if _, err := io.ReadFull(s.reader, hdr[:]); err != nil {
			// Once shutdown began, a read error is the close's own doing (the closed connection, or finalGoAway's read
			// deadline): not logged.
			if !quietRecvErr(err) && !s.IsClosed() {
				s.logger.Error(fmt.Sprintf("yamux: Failed to read header: %v", err))
			}
			return err
		}

		// Verify the version
		if hdr.Version() != protoVersion {
			s.logger.Error(fmt.Sprintf("yamux: Invalid protocol version: %d", hdr.Version()))
			return ErrInvalidVersion
		}

		mt := hdr.MsgType()
		if mt < typeData || mt > typeGoAway {
			return ErrInvalidMsgType
		}

		if err := handlers[mt](s, hdr); err != nil {
			return err
		}
	}
}

// quietRecvErr reports whether err, returned by the connection's Read in recvLoop, is an ordinary end of the
// connection that recvLoop does not log. It is true when err is, or wraps, one of five sentinels: io.EOF,
// net.ErrClosed, io.ErrClosedPipe, syscall.ECONNRESET or transport.ErrClosed. A *net.OpError (and the
// *os.SyscallError inside it) unwraps to these, so errors.Is finds them.
//
// Yamux-internal errors (ErrSessionShutdown, ErrStreamClosed and the GoAwayError family) are not in the set: the
// conn's Read does not produce them, so they never reach this check. A websocket close with an abnormal status is
// logged on purpose: handleReadError maps only the normal and going-away statuses to io.EOF, and every other status
// arrives as an untyped library error. Known gap: on Windows a reset is WSAECONNRESET, which syscall.ECONNRESET does
// not match, so it is logged there (no Windows CI covers this).
func quietRecvErr(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, transport.ErrClosed)
}

// handleStreamMessage handles either a data or window update frame
func (s *Session) handleStreamMessage(hdr header) error {
	// The frame size limit comes first, so it also bounds DATA for a stream that is only drained. Only DATA carries a
	// payload length: a window update's length is a window delta or an error code.
	if hdr.MsgType() == typeData && hdr.Length() > s.config.MaxReceiveFrameSize {
		err := errors.E(s.ctx, errors.CatProtocol, errors.TypeFrameTooLarge, fmt.Errorf("frame too large (stream: %d, length: %d, max: %d)", hdr.StreamID(), hdr.Length(), s.config.MaxReceiveFrameSize))
		s.logger.Error(fmt.Sprintf("yamux: %v", err))
		return err
	}

	// Check for a new stream creation
	id := hdr.StreamID()
	flags := hdr.Flags()
	if flags&flagSYN == flagSYN {
		if err := s.incomingStream(id); err != nil {
			return err
		}
	}

	// Get the stream
	s.streamLock.Lock()
	stream := s.streams[id]
	s.streamLock.Unlock()

	// If we do not have a stream, likely we sent a RST and/or closed the stream for reading.
	if stream == nil {
		// Drain any data on the wire. A short drain leaves the reader mid-frame: end the session with the read's error.
		if hdr.MsgType() == typeData && hdr.Length() > 0 {
			if _, err := io.CopyN(io.Discard, s.reader, int64(hdr.Length())); err != nil {
				if errors.Is(err, io.EOF) {
					return io.ErrUnexpectedEOF
				}
				return err
			}
		}
		return nil
	}

	// Check if this is a window update
	if hdr.MsgType() == typeWindowUpdate {
		if err := stream.incrSendWindow(hdr, flags); err != nil {
			s.logger.Error(fmt.Sprintf("yamux: %v", err))
			return err
		}
		return nil
	}

	// Read the new data
	if err := stream.readData(hdr, flags, s.reader); err != nil {
		return err
	}
	return nil
}

// sendRST queues an RST for stream id from the receive loop: it refuses or abandons a stream the peer opened. Called
// without streamLock: the send may wait for room in the control lane.
func (s *Session) sendRST(id uint32) error {
	return s.sendMsg(encode(typeWindowUpdate, flagRST, id, 0), nil, nil, false)
}

// handlePing is invoked for a typePing frame
func (s *Session) handlePing(hdr header) error {
	flags := hdr.Flags()
	pingID := hdr.Length()

	// Check if this is a query, respond back in a separate context so we
	// don't interfere with the receiving thread blocking for the write.
	if flags&flagSYN == flagSYN {
		if !chans.TryPut(s.pongCh, pingID) {
			if m, ok := s.logPingDrop.message(time.Now(), "yamux: dropped ping reply"); ok {
				s.logger.Warn(m)
			}
		}
		return nil
	}

	// Handle a response
	s.pingLock.Lock()
	// If we have an active ping, and this is a response to that active
	// ping, complete the ping.
	if s.activePing != nil && s.activePing.id == pingID {
		// Don't assume that the peer won't send multiple responses for
		// the same ping.
		select {
		case s.activePing.pingResponse <- struct{}{}:
		default:
		}
	}
	s.pingLock.Unlock()
	return nil
}

// handleGoAway is invokde for a typeGoAway frame
func (s *Session) handleGoAway(hdr header) error {
	code := hdr.Length()
	switch code {
	case goAwayNormal:
		// The peer is going away gracefully: refuse new streams, keep reading so open streams drain.
		s.remoteGoAway.Store(true)
		return nil
	case goAwayProtoErr:
		s.logger.Error("yamux: received protocol error go away")
	case goAwayInternalErr:
		s.logger.Error("yamux: received internal error go away")
	default:
		s.logger.Error(fmt.Sprintf("yamux: received go away with error code: %d", code))
	}
	return goAwayErr(s.ctx, code, true)
}

// incomingStream is used to create a new incoming stream. It runs on the receive loop. A returned error ends the
// session: only a protocol violation (an invalid or duplicate stream ID, which recv answers with a protocol-error
// GoAway) or a failed send returns one; a stream it refuses gets an RST and the session goes on.
//
// It decides under streamLock but sends with the lock released, so a full control lane never parks the receive loop
// while it holds the lock. The receive loop is the only goroutine that registers the peer's stream IDs, so the checks
// made before the stream is built still hold when it is registered: no ID can appear, and numIncomingStreams can only
// have gone down.
func (s *Session) incomingStream(id uint32) error {
	if id == 0 {
		// 0 is the session ID: no stream may use it.
		s.logger.Error("yamux: stream opened with the session ID 0")
		return ErrInvalidStreamID
	}
	if s.client != (id%2 == 0) {
		s.logger.Error("yamux: both endpoints are clients")
		return ErrInvalidStreamID
	}
	// Reject immediately if we are doing a go away
	if atomic.LoadInt32(&s.localGoAway) == 1 {
		return s.sendRST(id)
	}

	// Check before allocating anything, so a SYN flood past the limit costs no span, reservation or stream.
	s.streamLock.Lock()
	_, dup := s.streams[id]
	full := s.numIncomingStreams >= s.config.MaxIncomingStreams
	s.streamLock.Unlock()
	switch {
	case dup:
		s.logger.Error("yamux: duplicate stream declared")
		return ErrDuplicateStream
	case full:
		if m, ok := s.logStreamCap.message(time.Now(), "yamux: MaxIncomingStreams exceeded, forcing stream reset"); ok {
			s.logger.Warn(m)
		}
		return s.sendRST(id)
	}

	// Allocate a new stream. A refused reservation resets only this stream.
	span, err := s.newMemoryManager()
	if err != nil {
		if m, ok := s.logReserve.message(time.Now(), fmt.Sprintf("yamux: failed to create resource span, forcing stream reset: %v", err)); ok {
			s.logger.Warn(m)
		}
		return s.sendRST(id)
	}
	if err := span.ReserveMemory(initialStreamWindow, 255); err != nil {
		span.Done()
		if m, ok := s.logReserve.message(time.Now(), fmt.Sprintf("yamux: memory reservation refused, forcing stream reset: %v", err)); ok {
			s.logger.Warn(m)
		}
		return s.sendRST(id)
	}
	stream := newStream(s, id, streamSYNReceived, initialStreamWindow, span)

	s.streamLock.Lock()
	s.numIncomingStreams++
	s.streams[id] = stream
	// Check if we've exceeded the backlog
	stream.backlogged = true
	accepted := s.enqueueAccept(stream)
	var held sendItem
	if !accepted {
		// Never queued, so not a dead backlog entry for deleteStream to count.
		stream.backlogged = false
		// A never-accepted stream holds no front, but the returned item is never ignored. deleteStream ends the span.
		held = s.deleteStream(id)
	}
	s.streamLock.Unlock()
	releaseFront(s.ctx, held) // outside streamLock (deleteStream)

	if accepted {
		return nil
	}
	if m, ok := s.logBacklog.message(time.Now(), "yamux: backlog exceeded, forcing stream reset"); ok {
		s.logger.Warn(m)
	}
	return s.sendRST(id)
}

// enqueueAccept puts stream in the accept backlog without waiting and reports whether it did. When the backlog is full
// and holds streams the peer already reset (backlogDead > 0) it sweeps them out first (sweepBacklog) and tries again,
// so a dead stream never costs a live one its slot. A backlog full of live streams costs no sweep: the SYN is refused
// at once. Called on the receive loop with streamLock held.
func (s *Session) enqueueAccept(stream *Stream) bool {
	if chans.TryPut(s.acceptCh, stream) {
		return true
	}
	if s.backlogDead == 0 {
		return false
	}
	s.sweepBacklog()
	return chans.TryPut(s.acceptCh, stream)
}

// sweepBacklog takes every stream out of the accept backlog, drops the ones deleted while they waited (backlogged
// false, counted in backlogDead) and puts the live ones back in their arrival order. It never waits and does at most
// two channel operations per backlog slot: the receive loop is the backlog's only producer, so while it holds
// streamLock nothing is added, and the live streams it took out fit again. AcceptStream may take streams concurrently:
// it only removes from the head, so it sees the live streams in order, before or after the sweep, and blocks (rather
// than missing one) while they are out. A stream deleted between its removal here and its re-queue stays counted and is
// skipped later as any dead entry is. Called with streamLock held.
func (s *Session) sweepBacklog() {
	if s.backlogLive == nil {
		s.backlogLive = make([]*Stream, 0, cap(s.acceptCh))
	}
	live := s.backlogLive[:0]
	for {
		stream, ok, _ := chans.TryGet(s.acceptCh)
		if !ok {
			break
		}
		if !stream.backlogged {
			s.backlogDead--
			continue
		}
		live = append(live, stream)
	}
	for _, stream := range live {
		if !chans.TryPut(s.acceptCh, stream) {
			// Unreachable while the receive loop is the only producer: the stream is still registered, so it is not
			// lost to the session, only to AcceptStream.
			s.logger.Error(fmt.Sprintf("yamux: accept backlog sweep could not re-queue stream %d", stream.id))
		}
	}
	clear(live)
	s.backlogLive = live[:0]
}

// closeStream is used to close a stream once both sides have
// issued a close. If there was an in-flight SYN and the stream
// was not yet established, then this will give the credit back. It releases the stream's held front item after it
// unlocked streamLock (see removeStream).
func (s *Session) closeStream(id uint32) {
	releaseFront(s.ctx, s.removeStream(id))
}

// removeStream is closeStream without the release: it removes the stream id and returns its held front item (zero when
// none), which the caller releases once it holds no lock (releaseFront): a Vec's completion may re-enter the session,
// or write to the stream (WriteVec's fail resets under sendMu).
func (s *Session) removeStream(id uint32) sendItem {
	s.streamLock.Lock()
	defer s.streamLock.Unlock()
	if _, ok := s.inflight[id]; ok {
		s.releaseSYN()
		delete(s.inflight, id)
	}
	return s.deleteStream(id)
}

// releaseSYN gives back a backlog token OpenStream took from synCh. An empty synCh means the tracking is broken; it is
// logged.
func (s *Session) releaseSYN() {
	if _, ok, _ := chans.TryGet(s.synCh); !ok {
		s.logger.Error("yamux: SYN tracking out of sync")
	}
}

// deleteStream removes the stream id. It returns the stream's held front item (zero when none), which the caller
// releases after it unlocks streamLock: a Vec's completion may re-enter the session. Called with streamLock held.
func (s *Session) deleteStream(id uint32) sendItem {
	str, ok := s.streams[id]
	if !ok {
		return sendItem{}
	}
	if s.client == (id%2 == 0) {
		if s.numIncomingStreams == 0 {
			s.logger.Error("yamux: numIncomingStreams underflow")
			// prevent the creation of any new streams
			s.numIncomingStreams = math.MaxUint32
		} else {
			s.numIncomingStreams--
		}
	}
	if str.backlogged {
		// It waits in the accept backlog: AcceptStream skips it, or the next sweep drops it (enqueueAccept).
		str.backlogged = false
		s.backlogDead++
	}
	delete(s.streams, id)
	// A front item held for the stream's open unit waits for a last frame that now never comes: take it out of the
	// queue here (the fence: no putFront of the stream is admitted after it), or it keeps its Vec and the stream's flow
	// in the queue until the session drains (P1 rev, astra 2 / fable 1). The caller releases it.
	held := s.queue.dropFront(&str.flow)
	str.memorySpan.Done()
	return held
}

// releaseFront releases it, with ctx (the session's context), when it is a held front item (Session.deleteStream
// returned it). The caller holds no lock.
func releaseFront(ctx gcontext.Context, it sendItem) {
	if it.front {
		it.release(ctx)
	}
}

// establishStream is used to mark a stream that was in the SYN Sent state as established. It gives the open's backlog
// token back only when the open was still in flight: a peer that repeats ACK on an established stream must not drain
// the tokens of other opens.
func (s *Session) establishStream(id uint32) {
	s.streamLock.Lock()
	_, inflight := s.inflight[id]
	if inflight {
		delete(s.inflight, id)
		s.releaseSYN()
	}
	s.streamLock.Unlock()
	if inflight {
		return
	}
	if m, ok := s.logNoInflight.message(time.Now(), "yamux: ACK for a stream without an inflight SYN"); ok {
		s.logger.Error(m)
	}
}

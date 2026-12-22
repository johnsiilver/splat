// Package transport holds the pieces of claw's rpc/transport package that the yamux copy uses: Vec (vec.go, copied
// with its interfaces, WriteVec, WriteBuffers and TakeHead left out), ErrClosed and CloseTimeout. Copied from claw
// (languages/go/rpc/transport) so goproc does not depend on the claw module.
package transport

import (
	"time"

	"github.com/gostdlib/base/context"
	"github.com/johnsiilver/splat/errors"
)

// CloseTimeout bounds how long a close waits for a graceful finish (a close frame or a final message reaching a peer)
// before it force-closes the byte stream. It is the Python transports' DEFAULT_CLOSE_TIMEOUT, so both languages give a
// peer that stopped reading the same time.
const CloseTimeout = 2 * time.Second

// ErrClosed is what every listener and transport in this tree reports once it is closed.
//
// It lives here because Listener.Close's contract names it: a caller programming against the
// Listener interface has to be able to match the error without importing the concrete transport.
// Each transport used to declare its own errors.New("transport closed"), so errors.Is between two
// of them was false and the interface's promise could not actually be checked.
//
// It is an errors.Error of Category errors.CatTransport and Type errors.TypeTransportClosed, built once: match it with
// errors.Is, never ==.
var ErrClosed error = errors.E(context.Background(), errors.CatTransport, errors.TypeTransportClosed, errors.New("transport closed"))

package yamux

import "crypto/tls"

// hasConnectionState is implemented by underlying connections that terminate TLS,
// such as *tls.Conn. It matches the standard library tls.Conn.ConnectionState signature.
type hasConnectionState interface {
	ConnectionState() tls.ConnectionState
}

// ConnectionState returns the TLS connection state of the underlying connection.
// The boolean is false when the underlying connection is not TLS-terminated.
func (s *Session) ConnectionState() (tls.ConnectionState, bool) {
	c, ok := s.conn.(hasConnectionState)
	if !ok {
		return tls.ConnectionState{}, false
	}
	return c.ConnectionState(), true
}

// ConnectionState returns the TLS connection state of the session's underlying
// connection. See Session.ConnectionState.
func (s *Stream) ConnectionState() (tls.ConnectionState, bool) {
	return s.session.ConnectionState()
}

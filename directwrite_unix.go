//go:build darwin || linux

package yamux

import (
	"net"

	"golang.org/x/sys/unix"
)

func directWriterFor(conn net.Conn) *directWriter {
	c, ok := conn.(*net.UnixConn)
	if !ok {
		return nil
	}
	addr, ok := c.LocalAddr().(*net.UnixAddr)
	if !ok || addr == nil || addr.Net != "unix" {
		return nil
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return nil
	}
	var sendBuf int
	var optErr error
	err = raw.Control(func(fd uintptr) {
		sendBuf, optErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
	})
	if err != nil || optErr != nil || sendBuf/2 < headerSize {
		return nil
	}
	return &directWriter{
		maxFrame: min(directWriteMax, sendBuf/2),
		write: func(p []byte) (int, error) {
			var n int
			var writeErr error
			err := raw.Control(func(fd uintptr) {
				n, writeErr = unix.SendmsgN(int(fd), p, nil, nil, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL)
			})
			if err != nil {
				return 0, err
			}
			if writeErr == unix.EAGAIN || writeErr == unix.EWOULDBLOCK || writeErr == unix.EINTR {
				return 0, nil
			}
			return n, writeErr
		},
	}
}

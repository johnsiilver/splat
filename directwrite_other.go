//go:build !darwin && !linux

package yamux

import "net"

func directWriterFor(net.Conn) *directWriter { return nil }

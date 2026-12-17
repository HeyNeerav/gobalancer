package proxy

import (
	"errors"
	"io"
	"log"
	"net"
	"syscall"
)

type closeWriter interface {
	CloseWrite() error
}

func isClosedConnErr(err error) bool {
	return errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ENOTCONN) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET)
}

func Proxy(src, dst net.Conn) {

	_, err := io.Copy(dst, src)

	if halfConn, ok := dst.(closeWriter); ok {
		if err := halfConn.CloseWrite(); err != nil && !isClosedConnErr(err) {
			log.Printf("CloseWrite error: %v", err)
		}
	}

	if err != nil && !isClosedConnErr(err) {
		log.Printf(
			"Copy error (%s -> %s): %v",
			src.RemoteAddr(),
			dst.RemoteAddr(),
			err,
		)
	}
}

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

	if err == nil {
		if halfConn, ok := dst.(closeWriter); ok {
			if cwErr := halfConn.CloseWrite(); cwErr != nil && !isClosedConnErr(cwErr) {
				log.Printf("CloseWrite error: %v", cwErr)
			}
		}

		return
	}

	_ = dst.Close()
	_ = src.Close()

	if !isClosedConnErr(err) {
		log.Printf(
			"Copy error (%s -> %s): %v",
			src.RemoteAddr(),
			dst.RemoteAddr(),
			err,
		)
	}
}

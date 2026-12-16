package proxy

import (
	"io"
	"log"
	"net"
	"sync"
	"errors"
	"syscall"
)

type closeWriter interface {
	CloseWrite() error
}

func isClosedConnErr(err error) bool {
	return errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ENOTCONN)
}

func Proxy(src, dst net.Conn, wg *sync.WaitGroup) {
	defer wg.Done()

	_, copyErr := io.Copy(dst, src)

	if halfConn, ok := dst.(closeWriter); ok {
		if err := halfConn.CloseWrite(); err != nil && !isClosedConnErr(err) {
			log.Printf("CloseWrite error: %v", err)
		}
	}

	if copyErr != nil && !isClosedConnErr(copyErr) {
		log.Printf(
			"Copy error (%s -> %s): %v",
			src.RemoteAddr(),
			dst.RemoteAddr(),
			copyErr,
		)
	}
}

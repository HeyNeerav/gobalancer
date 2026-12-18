package proxy

import (
	"errors"
	"io"
	"log/slog"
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
				slog.Warn("CloseWrite error", "error", cwErr)
			}
		}

		return
	}

	_ = dst.Close()
	_ = src.Close()

	if !isClosedConnErr(err) {
		slog.Error(
			"Copy error",
			"src", src.RemoteAddr(),
			"dst", dst.RemoteAddr(),
			"error", err,
		)
	}
}

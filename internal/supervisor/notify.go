//go:build !windows

package supervisor

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

// NotifySocketName converts a NOTIFY_SOCKET value to a net.UnixAddr name.
// Values beginning with "@" are abstract-namespace sockets and map to a
// leading NUL byte ("\x00"); plain paths are returned unchanged.
func NotifySocketName(path string) string {
	if strings.HasPrefix(path, "@") {
		return "\x00" + path[1:]
	}
	return path
}

// SdNotify sends a single datagram to the systemd NOTIFY_SOCKET, if present.
// When NOTIFY_SOCKET is empty (not running under systemd) it is a silent no-op.
func SdNotify(state string) error {
	raw := os.Getenv("NOTIFY_SOCKET")
	if raw == "" {
		return nil
	}
	addr := &net.UnixAddr{Name: NotifySocketName(raw), Net: "unixgram"}
	conn, err := net.DialUnix("unixgram", nil, addr)
	if err != nil {
		return fmt.Errorf("sd_notify: dial %s: %w", raw, err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(state)); err != nil {
		return fmt.Errorf("sd_notify: write: %w", err)
	}
	return nil
}

// NotifyWatchdogTicker starts a background goroutine that sends WATCHDOG=1
// every WATCHDOG_USEC/2 microseconds when WATCHDOG_USEC is set. It returns
// immediately; passing a cancelled ctx or cancelling ctx stops the goroutine.
func NotifyWatchdogTicker(ctx context.Context) {
	raw := os.Getenv("WATCHDOG_USEC")
	if raw == "" {
		return
	}
	usec, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || usec <= 0 {
		return
	}
	interval := time.Duration(usec/2) * time.Microsecond
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// Errors are deliberately ignored: the Gateway keeps running
				// even if the notify socket disappears.
				_ = SdNotify("WATCHDOG=1")
			}
		}
	}()
}

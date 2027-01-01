package instancename

import (
	"os"
	"strings"
)

// Hostname returns the machine's real OS hostname (or COMPUTERNAME fallback),
// trimmed; empty string when the OS does not expose one.
func Hostname() string {
	if h, err := os.Hostname(); err == nil {
		if trimmed := strings.TrimSpace(h); trimmed != "" {
			return trimmed
		}
	}
	return strings.TrimSpace(os.Getenv("COMPUTERNAME"))
}

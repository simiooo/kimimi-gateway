//go:build windows

package supervisor

import "context"

// NotifySocketName normalizes a notify socket address; Windows has no
// abstract socket namespace, so the value is returned unchanged.
func NotifySocketName(path string) string { return path }

// SdNotify is a no-op on Windows.
func SdNotify(state string) error { return nil }

// NotifyWatchdogTicker is a no-op on Windows.
func NotifyWatchdogTicker(ctx context.Context) {}

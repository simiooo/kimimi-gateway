package main

import (
	"net/url"
	"strings"
)

// buildConnectBootstrapLink builds the compact HTTP landing link encoded in
// the bootstrap QR code and printed on the startup card. The bootstrap code
// lives in the URL fragment so it never reaches the server.
func buildConnectBootstrapLink(baseURL, code string) string {
	return strings.TrimRight(strings.TrimSpace(baseURL), "/") + "/connect#b=" + url.QueryEscape(strings.TrimSpace(code))
}

// buildConnectInviteLink builds the compact HTTP landing link encoded in the
// pairing QR code. The invite code lives in the URL fragment.
func buildConnectInviteLink(baseURL, code string) string {
	return strings.TrimRight(strings.TrimSpace(baseURL), "/") + "/connect#i=" + url.QueryEscape(strings.TrimSpace(code))
}

package main

import (
	"strings"
	"testing"
)

func TestConnectLinkBuilders(t *testing.T) {
	if got := buildConnectBootstrapLink("http://192.168.31.47:18800/", "K7M9-2Q4X"); got != "http://192.168.31.47:18800/connect#b=K7M9-2Q4X" {
		t.Fatalf("bootstrap link = %q", got)
	}
	if got := buildConnectBootstrapLink("http://192.168.31.47:18800", " K7M9-2Q4X "); got != "http://192.168.31.47:18800/connect#b=K7M9-2Q4X" {
		t.Fatalf("trimmed bootstrap link = %q", got)
	}
	if got := buildConnectInviteLink("http://192.168.31.47:18800/", "INV-123"); got != "http://192.168.31.47:18800/connect#i=INV-123" {
		t.Fatalf("invite link = %q", got)
	}
	if got := buildConnectBootstrapLink("http://h:18800", "a&b=c"); !strings.HasSuffix(got, "/connect#b=a%26b%3Dc") {
		t.Fatalf("escaped bootstrap link = %q", got)
	}
	if got := buildConnectInviteLink("http://h:18800", "a b"); !strings.HasSuffix(got, "/connect#i=a+b") {
		t.Fatalf("escaped invite link = %q", got)
	}
}

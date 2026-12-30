package main

import (
	"regexp"
	"strings"
	"testing"
)

var ansiEscapeRe = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func stripANSI(s string) string { return ansiEscapeRe.ReplaceAllString(s, "") }

func TestRenderTerminalQRWidthAndQuietZone(t *testing.T) {
	content := "kimiapp://bootstrap?url=http%3A%2F%2F192.168.31.47%3A18800&token=K7M9-2Q4X"
	out, err := renderTerminalQR(content, defaultQRMaxColumns)
	if err != nil {
		t.Fatalf("renderTerminalQR: %v", err)
	}
	plain := stripANSI(out)
	lines := strings.Split(strings.TrimSuffix(plain, "\n"), "\n")
	if len(lines) < 10 {
		t.Fatalf("unexpected qr height: %d lines", len(lines))
	}
	width := len([]rune(lines[0]))
	if width > defaultQRMaxColumns {
		t.Fatalf("qr width %d exceeds limit %d", width, defaultQRMaxColumns)
	}
	for i, line := range lines {
		if got := len([]rune(line)); got != width {
			t.Fatalf("line %d width = %d, want %d", i, got, width)
		}
	}
	// Quiet zone: at least 2 all-space lines top and bottom.
	topQuiet := 0
	for topQuiet < len(lines) && strings.TrimSpace(lines[topQuiet]) == "" {
		topQuiet++
	}
	if topQuiet < minQRQuietModules {
		t.Fatalf("top quiet zone = %d modules, want >= %d", topQuiet, minQRQuietModules)
	}
	bottomQuiet := 0
	for i := len(lines) - 1; i >= 0 && strings.TrimSpace(lines[i]) == ""; i-- {
		bottomQuiet++
	}
	if bottomQuiet < minQRQuietModules {
		t.Fatalf("bottom quiet zone = %d modules, want >= %d", bottomQuiet, minQRQuietModules)
	}
	// Left/right quiet zone: every line starts and ends with at least 2 spaces.
	for i, line := range lines {
		runes := []rune(line)
		left := 0
		for left < len(runes) && runes[left] == ' ' {
			left++
		}
		right := 0
		for right < len(runes) && runes[len(runes)-1-right] == ' ' {
			right++
		}
		if left < minQRQuietModules || right < minQRQuietModules {
			t.Fatalf("line %d horizontal quiet zone = %d/%d, want >= %d", i, left, right, minQRQuietModules)
		}
	}
	if !strings.ContainsAny(plain, "█▀▄") {
		t.Fatal("qr output lacks block characters")
	}
	if !strings.Contains(out, qrANSIStart) || !strings.Contains(out, qrANSIReset) {
		t.Fatal("qr output should force black-on-white ANSI colors")
	}
}

func TestRenderTerminalQRRejectsTooWideAndEmpty(t *testing.T) {
	if _, err := renderTerminalQR("", 96); err == nil {
		t.Fatal("expected error for empty content")
	}
	if _, err := renderTerminalQR("hello", 8); err == nil {
		t.Fatal("expected error when terminal width is too small")
	}
	long := strings.Repeat("a", 2000)
	if _, err := renderTerminalQR(long, defaultQRMaxColumns); err == nil {
		t.Fatal("expected error for over-wide qr")
	}
}

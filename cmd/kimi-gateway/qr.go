package main

import (
	"errors"
	"fmt"
	"strings"

	qrcode "github.com/skip2/go-qrcode"
)

const (
	defaultQRMaxColumns = 96
	minQRQuietModules   = 2
	qrANSIStart         = "\x1b[30;47m"
	qrANSIReset         = "\x1b[0m"
)

// renderTerminalQR renders content as a compact Unicode half-block QR code
// using explicit black-on-white ANSI colors so it scans on both dark and light
// terminal themes. The quiet zone from the encoder is kept (>= 2 modules on
// every side) and rows are padded so that half blocks pair cleanly.
func renderTerminalQR(content string, maxColumns int) (string, error) {
	if strings.TrimSpace(content) == "" {
		return "", errors.New("empty qr content")
	}
	if maxColumns <= 0 {
		maxColumns = defaultQRMaxColumns
	}
	q, err := qrcode.New(content, qrcode.Medium)
	if err != nil {
		return "", fmt.Errorf("encode qr: %w", err)
	}
	bitmap := q.Bitmap()
	width := len(bitmap)
	if width == 0 || len(bitmap[0]) != width {
		return "", errors.New("invalid qr bitmap")
	}
	if width > maxColumns {
		return "", fmt.Errorf("qr width %d exceeds terminal limit %d", width, maxColumns)
	}
	if quiet := detectedQuietZone(bitmap); quiet < minQRQuietModules {
		return "", fmt.Errorf("qr quiet zone %d below minimum %d", quiet, minQRQuietModules)
	}
	height := width
	if height%2 == 1 {
		height++
	}
	var b strings.Builder
	for y := 0; y < height; y += 2 {
		b.WriteString(qrANSIStart)
		for x := 0; x < width; x++ {
			top := y < width && bitmap[y][x]
			bottom := y+1 < width && bitmap[y+1][x]
			switch {
			case top && bottom:
				b.WriteRune('█')
			case top:
				b.WriteRune('▀')
			case bottom:
				b.WriteRune('▄')
			default:
				b.WriteRune(' ')
			}
		}
		b.WriteString(qrANSIReset)
		b.WriteByte('\n')
	}
	return b.String(), nil
}

// detectedQuietZone returns the minimum all-light margin width in modules.
func detectedQuietZone(bitmap [][]bool) int {
	n := len(bitmap)
	quiet := n
	for y := 0; y < n; y++ {
		left := 0
		for left < n && !bitmap[y][left] {
			left++
		}
		if left < quiet {
			quiet = left
		}
		right := 0
		for right < n && !bitmap[y][n-1-right] {
			right++
		}
		if right < quiet {
			quiet = right
		}
	}
	for x := 0; x < n; x++ {
		top := 0
		for top < n && !bitmap[top][x] {
			top++
		}
		if top < quiet {
			quiet = top
		}
		bottom := 0
		for bottom < n && !bitmap[n-1-bottom][x] {
			bottom++
		}
		if bottom < quiet {
			quiet = bottom
		}
	}
	return quiet
}

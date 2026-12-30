package main

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/httpapi"
)

const cardRule = "────────────────────────────────────────────────────────────"

func writeStartupCard(w io.Writer, s httpapi.StartupSummary, configPath string) {
	if w == nil {
		return
	}
	var b strings.Builder
	b.WriteString(cardRule + "\n")
	if s.Version != "" {
		fmt.Fprintf(&b, "  kimimi-gateway 已启动  (%s)\n", s.Version)
	} else {
		b.WriteString("  kimimi-gateway 已启动\n")
	}
	b.WriteString(cardRule + "\n")
	if s.PrimaryURL != "" {
		fmt.Fprintf(&b, "  手机连接地址  %s\n", s.PrimaryURL)
	}
	extraShown := 0
	for _, u := range s.LANURLs {
		if u == "" || u == s.PrimaryURL {
			continue
		}
		if extraShown >= 2 {
			break
		}
		fmt.Fprintf(&b, "  其它地址      %s\n", u)
		extraShown++
	}
	if s.LoopbackURL != "" {
		fmt.Fprintf(&b, "  本机地址      %s\n", s.LoopbackURL)
	}
	b.WriteString("  健康检查      /healthz  /readyz  /metrics\n")

	if s.NeedsBootstrap {
		b.WriteString("\n")
		if s.BootstrapCode != "" {
			fmt.Fprintf(&b, "  初始化码：%s\n", s.BootstrapCode)
			b.WriteString("  手机端不区分大小写，可不带短横线；也可以直接扫码免输入。\n")
			link := auth.BuildBootstrapURL(s.PrimaryURL, s.BootstrapCode)
			b.WriteString("\n  用手机相机或本 App 扫码，自动填入地址与初始化码：\n")
			if qr, err := renderTerminalQR(link, defaultQRMaxColumns); err == nil {
				b.WriteString(qr)
			} else {
				b.WriteString("  二维码尺寸超出当前终端宽度，请直接复制以下链接：\n")
				fmt.Fprintf(&b, "  %s\n", link)
			}
		} else {
			path := strings.TrimSpace(s.BootstrapFilePath)
			if path == "" {
				path = "<data_dir>/bootstrap_token"
			}
			fmt.Fprintf(&b, "  初始化码文件位置：%s\n", path)
		}
	} else {
		b.WriteString("\n")
		b.WriteString("  已有管理员账号，无需初始化。\n")
		cfgPath := strings.TrimSpace(configPath)
		if cfgPath == "" {
			cfgPath = "<config.yaml>"
		}
		fmt.Fprintf(&b, "  需要配对手机时，运行：kimimi-gateway pair --config %s\n", cfgPath)
	}
	b.WriteString(cardRule + "\n")
	b.WriteString("  日常日志输出到 stderr；systemd 下用 journalctl --user -u kimimi-gateway -f 查看\n")
	_, _ = io.WriteString(w, b.String())
}

func writePairCard(w io.Writer, res *pairResult, ttl time.Duration) {
	if w == nil || res == nil {
		return
	}
	var b strings.Builder
	b.WriteString(cardRule + "\n")
	b.WriteString("  kimimi-gateway 手机配对邀请\n")
	b.WriteString(cardRule + "\n")
	fmt.Fprintf(&b, "  手机连接地址  %s\n", res.BaseURL)
	fmt.Fprintf(&b, "  邀请链接      %s\n", res.PairURL)
	expires := time.UnixMilli(res.ExpiresAtMs).Local().Format("2006-01-02 15:04:05")
	fmt.Fprintf(&b, "  有效期        %s（至 %s）\n", formatTTLChinese(ttl), expires)
	fmt.Fprintf(&b, "  可用次数      %d 次\n", res.MaxUses)
	if res.LoopbackOnly {
		b.WriteString("  提示：当前仅监听本机回环，手机如需连接请将 listen_addr 改为 0.0.0.0:18800\n")
	}
	b.WriteString("\n")
	if qr, err := renderTerminalQR(res.PairURL, defaultQRMaxColumns); err == nil {
		b.WriteString("  扫码连接：\n")
		b.WriteString(qr)
		b.WriteString("  用手机相机或本 App「扫码连接」扫描上方二维码即可加入。\n")
	} else {
		b.WriteString("  二维码尺寸超出当前终端宽度，请直接复制上方邀请链接。\n")
		b.WriteString("  用手机相机或本 App「扫码连接」扫码，或手动粘贴邀请链接即可加入。\n")
	}
	b.WriteString(cardRule + "\n")
	_, _ = io.WriteString(w, b.String())
}

func formatTTLChinese(d time.Duration) string {
	if d <= 0 {
		return "15 分钟"
	}
	switch {
	case d%time.Hour == 0:
		return fmt.Sprintf("%d 小时", int(d/time.Hour))
	case d%time.Minute == 0:
		return fmt.Sprintf("%d 分钟", int(d/time.Minute))
	case d%time.Second == 0:
		return fmt.Sprintf("%d 秒", int(d/time.Second))
	default:
		return d.String()
	}
}

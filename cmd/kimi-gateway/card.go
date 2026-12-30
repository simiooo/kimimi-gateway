package main

import (
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/httpapi"
)

const cardRule = "────────────────────────────────────────────────────────────"

func writeStartupCard(w io.Writer, s httpapi.StartupSummary, configPath string, langOpt ...cliLang) {
	if w == nil {
		return
	}
	t := textFor(pickCLILang(langOpt))
	var b strings.Builder
	b.WriteString(cardRule + "\n")
	if s.Version != "" {
		fmt.Fprintf(&b, t.cardTitleFmt, s.Version)
	} else {
		b.WriteString(cardRule + "\n")
		b.WriteString("  kimimi-gateway\n")
	}
	b.WriteString(cardRule + "\n")
	if s.PrimaryURL != "" {
		fmt.Fprintf(&b, "  %s  %s\n", t.labelMobileURL, s.PrimaryURL)
	}
	if s.LoopbackOnly {
		b.WriteString(t.loopbackListenWarn)
	}
	if len(s.AllInterfaceURLs) > 0 {
		fmt.Fprintf(&b, "  %s\n", fmt.Sprintf(t.labelAllInterfacesFmt, len(s.AllInterfaceURLs)))
		nameWidth := 0
		for _, info := range s.AllInterfaceURLs {
			if n := len([]rune(info.Name)); n > nameWidth {
				nameWidth = n
			}
		}
		for _, info := range s.AllInterfaceURLs {
			name := info.Name
			if name == "" {
				name = "-"
			}
			pad := strings.Repeat(" ", nameWidth-len([]rune(name)))
			tag := ""
			if info.URL == s.PrimaryURL && s.PrimaryURL != "" {
				tag = t.recommendedTag
			}
			fmt.Fprintf(&b, "    %s%s  %s%s\n", name, pad, info.URL, tag)
		}
	} else {
		extraShown := 0
		for _, u := range s.LANURLs {
			if u == "" || u == s.PrimaryURL {
				continue
			}
			if extraShown >= 2 {
				break
			}
			fmt.Fprintf(&b, "  %s  %s\n", t.labelOtherURL, u)
			extraShown++
		}
	}
	if s.LoopbackURL != "" {
		fmt.Fprintf(&b, "  %s  %s\n", t.labelLocalURL, s.LoopbackURL)
	}
	fmt.Fprintf(&b, "  %s  /healthz  /readyz  /metrics\n", t.labelHealth)

	if s.NeedsBootstrap {
		b.WriteString("\n")
		if s.BootstrapCode != "" {
			fmt.Fprintf(&b, t.initCodeFmt, s.BootstrapCode)
			b.WriteString(t.initCodeHint)
			link := buildConnectBootstrapLink(s.PrimaryURL, s.BootstrapCode)
			fmt.Fprintf(&b, "  %s  %s\n", t.labelScanLink, link)
			if s.LoopbackOnly {
				b.WriteString(t.loopbackQRDisabledHint)
			} else {
				b.WriteString(t.initCodeQRHint)
				if qr, err := renderTerminalQR(link, defaultQRMaxColumns); err == nil {
					b.WriteString(qr)
				} else {
					b.WriteString(t.qrTooWideHint)
					fmt.Fprintf(&b, "  %s\n", link)
				}
			}
		} else {
			path := strings.TrimSpace(s.BootstrapFilePath)
			if path == "" {
				path = "<data_dir>/bootstrap_token"
			}
			fmt.Fprintf(&b, t.initCodeFileFmt, path)
		}
	} else {
		b.WriteString("\n")
		b.WriteString(t.alreadyAdminLine)
		cfgPath := strings.TrimSpace(configPath)
		if cfgPath == "" {
			cfgPath = "<config.yaml>"
		}
		fmt.Fprintf(&b, t.pairCmdHintFmt, cfgPath)
	}
	b.WriteString(cardRule + "\n")
	b.WriteString(t.logFooter)
	_, _ = io.WriteString(w, b.String())
}

func writePairCard(w io.Writer, res *pairResult, ttl time.Duration, langOpt ...cliLang) {
	if w == nil || res == nil {
		return
	}
	lang := pickCLILang(langOpt)
	t := textFor(lang)
	var b strings.Builder
	b.WriteString(cardRule + "\n")
	b.WriteString(t.pairCardTitle)
	b.WriteString(cardRule + "\n")
	scanLink := ""
	if code := pairInviteCode(res); code != "" {
		scanLink = buildConnectInviteLink(res.BaseURL, code)
	}
	fmt.Fprintf(&b, "  %s  %s\n", t.pairLabelBase, res.BaseURL)
	fmt.Fprintf(&b, "  %s  %s\n", t.pairLabelInvite, res.PairURL)
	if scanLink != "" {
		fmt.Fprintf(&b, "  %s  %s\n", t.labelScanLink, scanLink)
	}
	expires := time.UnixMilli(res.ExpiresAtMs).Local().Format("2006-01-02 15:04:05")
	if lang == langZH {
		fmt.Fprintf(&b, "  %s  %s（至 %s）\n", t.pairLabelTTL, formatTTLChinese(ttl), expires)
	} else {
		fmt.Fprintf(&b, "  %s  %s (until %s)\n", t.pairLabelTTL, formatTTLEN(ttl), expires)
	}
	maxUsesStr := fmt.Sprintf(t.maxUsesFmt, res.MaxUses)
	if lang != langZH {
		maxUsesStr = pluralUsesEN(res.MaxUses)
	}
	fmt.Fprintf(&b, "  %s  %s\n", t.pairLabelMaxUses, maxUsesStr)
	if res.LoopbackOnly {
		b.WriteString(t.loopbackWarn)
	}
	b.WriteString("\n")
	qrContent := scanLink
	if qrContent == "" {
		qrContent = res.PairURL
	}
	if qr, err := renderTerminalQR(qrContent, defaultQRMaxColumns); err == nil {
		b.WriteString(t.qrScanLabel)
		b.WriteString(qr)
		b.WriteString(t.pairQRFooter)
	} else {
		b.WriteString(t.pairQRTooWideHint)
		b.WriteString(t.pairQRTip)
	}
	b.WriteString(cardRule + "\n")
	_, _ = io.WriteString(w, b.String())
}

func pairInviteCode(res *pairResult) string {
	if code := strings.TrimSpace(res.Code); code != "" {
		return code
	}
	if u, err := url.Parse(strings.TrimSpace(res.PairURL)); err == nil {
		return strings.TrimSpace(u.Query().Get("code"))
	}
	return ""
}

func pluralUsesEN(n int) string {
	if n == 1 {
		return "1 use"
	}
	return fmt.Sprintf("%d uses", n)
}

func formatTTLEN(d time.Duration) string {
	if d <= 0 {
		return "15m"
	}
	return d.Round(time.Second).String()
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

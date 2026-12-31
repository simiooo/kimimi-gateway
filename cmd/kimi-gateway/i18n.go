package main

import (
	"os"
	"strings"
)

type cliLang string

const (
	langZH cliLang = "zh"
	langEN cliLang = "en"
)

func normalizeCLILang(raw string) (cliLang, bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if i := strings.IndexByte(s, '.'); i >= 0 {
		s = s[:i]
	}
	if i := strings.IndexByte(s, '@'); i >= 0 {
		s = s[:i]
	}
	switch {
	case s == "" || s == "c" || s == "posix":
		return "", false
	case strings.HasPrefix(s, "zh"):
		return langZH, true
	default:
		return langEN, true
	}
}

// resolveCLILang resolves output language by priority: explicit --lang flag,
// KIMI_GATEWAY_LANG, LC_ALL, LC_MESSAGES, LANG; falls back to English.
func resolveCLILang(explicit string) cliLang {
	if strings.TrimSpace(explicit) != "" {
		l, _ := normalizeCLILang(explicit)
		if l == "" {
			return langEN
		}
		return l
	}
	if raw := os.Getenv("KIMI_GATEWAY_LANG"); strings.TrimSpace(raw) != "" {
		l, ok := normalizeCLILang(raw)
		if ok {
			return l
		}
	}
	for _, key := range []string{"LC_ALL", "LC_MESSAGES", "LANG"} {
		if l, ok := normalizeCLILang(os.Getenv(key)); ok {
			return l
		}
	}
	return langEN
}

func preScanLangArg(args []string) string {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--lang" || a == "-lang" {
			if i+1 < len(args) {
				return args[i+1]
			}
		}
		for _, prefix := range []string{"--lang=", "-lang="} {
			if strings.HasPrefix(a, prefix) {
				return strings.TrimPrefix(a, prefix)
			}
		}
	}
	return ""
}

func pickCLILang(langOpt []cliLang) cliLang {
	if len(langOpt) > 0 && langOpt[0] != "" {
		return langOpt[0]
	}
	return langZH
}

type cliText struct {
	flagConfigDesc    string
	flagDataDirDesc   string
	flagLangDesc      string
	flagUsernameDesc  string
	flagPasswordDesc  string
	flagURLDesc       string
	flagTTLDesc       string
	flagMaxUsesDesc   string
	flagJSONDesc      string
	usageLine         string
	loadConfigPrefix  string
	serveErrPrefix    string
	createAdminErrPfx string
	pairErrPrefix     string
	adminCreatedFmt   string
	adminExistsFmt    string

	cardTitleFmt           string
	labelMobileURL         string
	labelOtherURL          string
	labelLocalURL          string
	labelHealth            string
	labelScanLink          string
	labelAllInterfacesFmt  string
	recommendedTag         string
	loopbackListenWarn     string
	loopbackQRDisabledHint string
	initCodeFmt            string
	initCodeHint           string
	initCodeQRHint         string
	initCodeFileFmt        string
	qrTooWideHint          string
	alreadyAdminLine       string
	pairCmdHintFmt         string
	logFooter              string

	pairCardTitle     string
	pairLabelBase     string
	pairLabelInvite   string
	pairLabelTTL      string
	pairLabelMaxUses  string
	maxUsesFmt        string
	loopbackWarn      string
	qrScanLabel       string
	pairQRFooter      string
	pairQRTooWideHint string
	pairQRTip         string
}

func textFor(lang cliLang) cliText {
	if lang == langZH {
		return cliText{
			flagConfigDesc:    "配置文件路径 (YAML)",
			flagDataDirDesc:   "覆盖配置中的 server.data_dir 数据目录",
			flagLangDesc:      "界面语言：zh 或 en（默认读取 KIMI_GATEWAY_LANG 或系统 LANG）",
			flagUsernameDesc:  "管理员用户名",
			flagPasswordDesc:  "管理员密码（推荐用环境变量 KIMI_GATEWAY_ADMIN_PASSWORD 或标准输入传入）",
			flagURLDesc:       "写入邀请链接的手机可访问地址（默认自动选择局域网地址）",
			flagTTLDesc:       "邀请链接有效期",
			flagMaxUsesDesc:   "邀请码可使用次数",
			flagJSONDesc:      "输出机器可读 JSON，而不是人类可读配对卡",
			usageLine:         "用法: kimimi-gateway <serve|supervise|create-admin|pair|hook-relay|version> [参数]（加 --lang zh 或 --lang en 切换中英文）",
			loadConfigPrefix:  "读取配置失败：",
			serveErrPrefix:    "服务异常退出：",
			createAdminErrPfx: "创建管理员失败：",
			pairErrPrefix:     "生成配对邀请失败：",
			adminCreatedFmt:   "已创建管理员  user_id=%s  username=%s\n",
			adminExistsFmt:    "该管理员账号已存在  user_id=%s  username=%s\n",

			cardTitleFmt:           "  kimimi-gateway 已启动  (%s)\n",
			labelMobileURL:         "手机连接地址",
			labelOtherURL:          "其它地址",
			labelLocalURL:          "本机地址",
			labelHealth:            "健康检查",
			labelScanLink:          "扫码链接",
			labelAllInterfacesFmt:  "全部网络接口（共 %d 个）",
			recommendedTag:         "  (推荐)",
			loopbackListenWarn:     "  注意：当前仅监听 127.0.0.1，手机连不上；请把配置文件 server.listen_addr 改为 \"0.0.0.0:18800\" 并重启后扫码连接\n",
			loopbackQRDisabledHint: "  当前仅监听回环地址，已跳过二维码（手机扫码无法打开 127.0.0.1）；按上方提示改为 0.0.0.0 重启后再扫码。\n",
			initCodeFmt:            "  初始化码：%s\n",
			initCodeHint:           "  手机端不区分大小写，可不带短横线；也可以直接扫码免输入。\n",
			initCodeQRHint:         "  用手机相机或本 App 扫下方二维码（相机扫码打开连接网页，点按钮跳转 App；App 内扫码直接识别）：\n",
			initCodeFileFmt:        "  初始化码文件位置：%s\n",
			qrTooWideHint:          "  二维码尺寸超出当前终端宽度，请直接复制以下链接：\n",
			alreadyAdminLine:       "  已有管理员账号，无需初始化。\n",
			pairCmdHintFmt:         "  需要配对手机时，运行：kimimi-gateway pair --lang zh --config %s\n",
			logFooter:              "  日常日志输出到 stderr；systemd 下用 journalctl --user -u kimimi-gateway -f 查看\n",

			pairCardTitle:     "  kimimi-gateway 手机配对邀请\n",
			pairLabelBase:     "手机连接地址",
			pairLabelInvite:   "邀请链接",
			pairLabelTTL:      "有效期",
			pairLabelMaxUses:  "可用次数",
			maxUsesFmt:        "%d 次",
			loopbackWarn:      "  提示：当前仅监听本机回环，手机如需连接请将 listen_addr 改为 0.0.0.0:18800\n",
			qrScanLabel:       "  扫码连接：\n",
			pairQRFooter:      "  手机相机扫码打开连接网页后点按钮跳转 App；用本 App「扫码连接」扫码可直接识别加入。\n",
			pairQRTooWideHint: "  二维码尺寸超出当前终端宽度，请直接复制上方扫描链接或邀请链接。\n",
			pairQRTip:         "  用手机相机扫码打开网页点按钮跳转 App，或用本 App「扫码连接」扫码，或手动粘贴邀请链接即可加入。\n",
		}
	}
	return cliText{
		flagConfigDesc:    "path to config yaml",
		flagDataDirDesc:   "override server.data_dir",
		flagLangDesc:      "output language: zh or en (default: KIMI_GATEWAY_LANG or system LANG)",
		flagUsernameDesc:  "admin username",
		flagPasswordDesc:  "admin password (prefer KIMI_GATEWAY_ADMIN_PASSWORD or stdin)",
		flagURLDesc:       "external gateway base URL embedded in the invite link",
		flagTTLDesc:       "invite validity duration",
		flagMaxUsesDesc:   "max invite uses",
		flagJSONDesc:      "output machine-readable JSON instead of the human-readable card",
		usageLine:         "usage: kimimi-gateway <serve|supervise|create-admin|pair|hook-relay|version> [flags] (use --lang zh or --lang en)",
		loadConfigPrefix:  "load config:",
		serveErrPrefix:    "serve error:",
		createAdminErrPfx: "create-admin error:",
		pairErrPrefix:     "pair error:",
		adminCreatedFmt:   "created admin user user_id=%s username=%s\n",
		adminExistsFmt:    "admin user already exists user_id=%s username=%s\n",

		cardTitleFmt:           "  kimimi-gateway started  (%s)\n",
		labelMobileURL:         "Mobile URL  ",
		labelOtherURL:          "Other URL   ",
		labelLocalURL:          "Local URL   ",
		labelHealth:            "Health      ",
		labelScanLink:          "Scan link   ",
		labelAllInterfacesFmt:  "All network interfaces (%d)",
		recommendedTag:         " (recommended)",
		loopbackListenWarn:     "  WARNING: listening on 127.0.0.1 only; phones cannot connect. Set server.listen_addr to \"0.0.0.0:18800\" in the config file and restart before scanning.\n",
		loopbackQRDisabledHint: "  Loopback-only listen: QR code skipped (phones cannot open 127.0.0.1). Set listen_addr to 0.0.0.0 and restart, then scan.\n",
		initCodeFmt:            "  Bootstrap code: %s\n",
		initCodeHint:           "  Case-insensitive; hyphen optional. Or scan the QR code to fill in automatically.\n",
		initCodeQRHint:         "  Scan with your phone camera or this app (camera opens the connect page and the button jumps into the app; in-app scan recognizes it directly):\n",
		initCodeFileFmt:        "  Bootstrap code file: %s\n",
		qrTooWideHint:          "  QR code is too wide for this terminal; copy this link instead:\n",
		alreadyAdminLine:       "  Admin account already initialized.\n",
		pairCmdHintFmt:         "  To pair a phone, run: kimimi-gateway pair --config %s\n",
		logFooter:              "  Logs go to stderr; under systemd view with: journalctl --user -u kimimi-gateway -f\n",

		pairCardTitle:     "  kimimi-gateway phone pairing invite\n",
		pairLabelBase:     "Mobile URL ",
		pairLabelInvite:   "Invite link",
		pairLabelTTL:      "Valid for  ",
		pairLabelMaxUses:  "Max uses   ",
		maxUsesFmt:        "%d",
		loopbackWarn:      "  Note: listening on loopback only; set listen_addr to 0.0.0.0:18800 for phone access\n",
		qrScanLabel:       "  Scan to pair:\n",
		pairQRFooter:      "  Phone camera opens the connect page and its button jumps into the app; the app's scan button recognizes the QR directly.\n",
		pairQRTooWideHint: "  QR code is too wide for this terminal; copy the scan link or invite link above.\n",
		pairQRTip:         "  Scan with your phone camera to open the page and jump to the app, use the app's scan button, or paste the invite link manually.\n",
	}
}

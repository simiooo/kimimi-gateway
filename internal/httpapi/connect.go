package httpapi

import (
	"io"
	"net/http"
)

// handleConnectLandingPage serves the public, self-contained QR landing page.
// The sensitive code never reaches the server: it lives only in the URL
// fragment (#b= for bootstrap, #i= for invite) and is parsed by browser JS.
func handleConnectLandingPage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = io.WriteString(w, connectLandingPageHTML)
}

const connectLandingPageHTML = `<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex,nofollow">
<title>kimimi 连接</title>
<style>
:root {
  color-scheme: light dark;
  --bg: #f2f4f8;
  --card: #ffffff;
  --text: #171a21;
  --muted: #5c6475;
  --border: #dfe3ec;
  --primary: #2f6bff;
  --primary-text: #ffffff;
  --secondary-bg: #eef1f7;
  --secondary-text: #1d2433;
  --code-bg: #f4f6fb;
  --warn: #b45309;
  --shadow: 0 18px 48px rgba(20, 30, 60, 0.14);
  --radius: 20px;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #0f1218;
    --card: #181d27;
    --text: #eef1f7;
    --muted: #9aa4b8;
    --border: #2c3442;
    --primary: #5b8cff;
    --primary-text: #0b1020;
    --secondary-bg: #232a37;
    --secondary-text: #eef1f7;
    --code-bg: #11151d;
    --warn: #fbbf24;
    --shadow: 0 18px 48px rgba(0, 0, 0, 0.45);
  }
}
* { box-sizing: border-box; }
html, body { margin: 0; padding: 0; }
body {
  min-height: 100vh;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 20px;
  background: var(--bg);
  color: var(--text);
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC",
    "Hiragino Sans GB", "Microsoft YaHei", "Noto Sans SC", Roboto, Ubuntu,
    Cantarell, "Helvetica Neue", Arial, sans-serif;
  line-height: 1.5;
}
.card {
  width: 100%;
  max-width: 460px;
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  box-shadow: var(--shadow);
  padding: 24px 22px 22px;
}
.topbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 14px;
}
.brand {
  font-size: 13px;
  font-weight: 600;
  letter-spacing: 0.04em;
  text-transform: uppercase;
  color: var(--muted);
}
.lang-btn {
  appearance: none;
  border: 1px solid var(--border);
  background: var(--secondary-bg);
  color: var(--secondary-text);
  border-radius: 999px;
  padding: 5px 12px;
  font-size: 13px;
  font-weight: 600;
  cursor: pointer;
}
h1 {
  margin: 0 0 6px;
  font-size: 22px;
  line-height: 1.3;
}
.subtitle {
  margin: 0 0 18px;
  font-size: 14px;
  color: var(--muted);
}
.label {
  font-size: 12px;
  font-weight: 600;
  letter-spacing: 0.03em;
  color: var(--muted);
  margin-bottom: 6px;
}
.origin-block { margin-bottom: 16px; }
.origin-row {
  display: flex;
  align-items: center;
  gap: 8px;
}
.origin {
  flex: 1 1 auto;
  min-width: 0;
  overflow-wrap: anywhere;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace;
  font-size: 15px;
  background: var(--code-bg);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 9px 12px;
}
.code-block { margin-bottom: 16px; }
.code-block[hidden], .deep-link-block[hidden], .actions[hidden], .manual[hidden], #openApp[hidden], .hint[hidden] { display: none; }
.code {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace;
  font-size: 30px;
  font-weight: 700;
  letter-spacing: 0.12em;
  text-align: center;
  padding: 14px 10px;
  background: var(--code-bg);
  border: 1px solid var(--border);
  border-radius: 14px;
  user-select: all;
}
.deep-link-block { margin-bottom: 16px; }
.deep-link {
  display: block;
  overflow-wrap: anywhere;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace;
  font-size: 12px;
  color: var(--muted);
  background: var(--code-bg);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 9px 12px;
}
.btn {
  appearance: none;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 100%;
  border-radius: 14px;
  border: 1px solid transparent;
  padding: 13px 16px;
  font-size: 16px;
  font-weight: 600;
  text-decoration: none;
  cursor: pointer;
  transition: transform 0.08s ease, opacity 0.15s ease;
}
.btn:active { transform: scale(0.985); }
.btn-primary {
  background: var(--primary);
  color: var(--primary-text);
}
.btn-secondary {
  background: var(--secondary-bg);
  color: var(--secondary-text);
  border-color: var(--border);
  font-size: 14px;
  padding: 10px 12px;
}
.btn-small {
  width: auto;
  flex: 0 0 auto;
  font-size: 13px;
  padding: 9px 12px;
  border-radius: 12px;
}
.actions {
  display: flex;
  flex-direction: column;
  gap: 8px;
  margin-top: 10px;
}
.hint {
  margin: 14px 0 0;
  font-size: 13px;
  color: var(--muted);
}
.manual { margin-top: 16px; }
.manual-row {
  display: flex;
  gap: 8px;
  align-items: stretch;
}
.manual input {
  flex: 1 1 auto;
  min-width: 0;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace;
  font-size: 18px;
  letter-spacing: 0.08em;
  text-align: center;
  text-transform: uppercase;
  color: var(--text);
  background: var(--code-bg);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 10px 12px;
}
.manual input::placeholder { color: var(--muted); }
.manual .btn { width: auto; flex: 0 0 auto; font-size: 14px; padding: 10px 14px; }
.toast {
  min-height: 18px;
  margin: 12px 0 0;
  font-size: 13px;
  color: var(--muted);
  text-align: center;
  overflow-wrap: anywhere;
}
</style>
</head>
<body>
<main class="card">
  <div class="topbar">
    <span class="brand">kimimi gateway</span>
    <button id="langToggle" type="button" class="lang-btn">EN</button>
  </div>
  <h1 id="title"></h1>
  <p id="subtitle" class="subtitle"></p>
  <section class="origin-block">
    <div id="originLabel" class="label"></div>
    <div class="origin-row">
      <code id="originText" class="origin"></code>
      <button id="copyOrigin" type="button" class="btn btn-secondary btn-small"></button>
    </div>
  </section>
  <section id="codeBlock" class="code-block" hidden>
    <div id="codeLabel" class="label"></div>
    <div id="codeValue" class="code"></div>
  </section>
  <section id="inviteLinkBlock" class="deep-link-block" hidden>
    <div id="inviteLinkLabel" class="label"></div>
    <code id="inviteLinkText" class="deep-link"></code>
  </section>
  <a id="openApp" class="btn btn-primary" href="#"></a>
  <div id="actions" class="actions">
    <button id="copyCode" type="button" class="btn btn-secondary"></button>
    <button id="copyParams" type="button" class="btn btn-secondary"></button>
  </div>
  <p id="hint" class="hint"></p>
  <form id="manualForm" class="manual" hidden>
    <label id="manualLabel" class="label" for="manualInput"></label>
    <div class="manual-row">
      <input id="manualInput" type="text" inputmode="text" autocomplete="off" autocapitalize="characters" spellcheck="false" maxlength="16">
      <button id="manualSubmit" type="submit" class="btn btn-primary"></button>
    </div>
  </form>
  <p id="toast" class="toast" role="status" aria-live="polite"></p>
</main>
<script>
(function () {
  'use strict';

  var TEXT = {
    zh: {
      toggle: 'EN',
      docTitle: 'kimimi 连接',
      bootstrapTitle: '初始化这台电脑',
      bootstrapSubtitle: '核对连接地址与初始化码，点下方按钮即可在 kimimi App 中一键填入。',
      inviteTitle: '接受配对邀请',
      inviteSubtitle: '核对连接地址，点下方按钮即可在 kimimi App 中接受邀请。',
      idleTitle: '连接到这台电脑',
      idleSubtitle: '首次初始化请扫描终端启动卡上的二维码，或手动输入终端显示的 8 位初始化码；日常配对请在电脑上运行 kimimi-gateway pair。',
      originLabel: '连接地址',
      codeLabel: '初始化码',
      inviteLinkLabel: '邀请链接',
      openBootstrap: '打开 kimimi App 一键填入',
      openInvite: '打开 kimimi App 接受邀请',
      copyOrigin: '复制地址',
      copyCode: '复制初始化码',
      copyParams: '复制初始化参数（链接）',
      copyInvite: '复制邀请链接',
      copyOriginDone: '已复制连接地址',
      copyCodeDone: '已复制初始化码',
      copyParamsDone: '已复制初始化参数',
      copyInviteDone: '已复制邀请链接',
      copyFailed: '复制失败，请长按手动复制',
      bootstrapHint: '如果按钮没反应，请手动打开 App，在初始化页输入上面的地址与初始化码。',
      inviteHint: '如果按钮没反应，请手动打开 App，在登录/邀请页粘贴上面的邀请链接。',
      idleHint: '也可以在下方手动输入 8 位初始化码：',
      manualLabel: '输入 8 位初始化码',
      manualPlaceholder: 'XXXX-XXXX',
      manualSubmit: '打开 App 初始化',
      manualInvalid: '请输入 8 位初始化码'
    },
    en: {
      toggle: '中文',
      docTitle: 'kimimi connect',
      bootstrapTitle: 'Set up this device',
      bootstrapSubtitle: 'Check the connection address and bootstrap code, then tap the button to fill them into the kimimi app.',
      inviteTitle: 'Accept pairing invite',
      inviteSubtitle: 'Check the connection address, then tap the button to accept the invite in the kimimi app.',
      idleTitle: 'Connect to this computer',
      idleSubtitle: 'For first-time setup, scan the QR code on the terminal startup card or enter the 8-character bootstrap code shown there. To pair another phone later, run kimimi-gateway pair on the computer.',
      originLabel: 'Connection address',
      codeLabel: 'Bootstrap code',
      inviteLinkLabel: 'Invite link',
      openBootstrap: 'Open kimimi app and fill in',
      openInvite: 'Open kimimi app to accept invite',
      copyOrigin: 'Copy address',
      copyCode: 'Copy bootstrap code',
      copyParams: 'Copy bootstrap link',
      copyInvite: 'Copy invite link',
      copyOriginDone: 'Address copied',
      copyCodeDone: 'Bootstrap code copied',
      copyParamsDone: 'Bootstrap link copied',
      copyInviteDone: 'Invite link copied',
      copyFailed: 'Copy failed, please long-press to copy manually',
      bootstrapHint: 'If the button does nothing, open the app manually and enter the address and bootstrap code on the setup page.',
      inviteHint: 'If the button does nothing, open the app manually and paste the invite link on the login/invite page.',
      idleHint: 'Or enter the 8-character bootstrap code below:',
      manualLabel: 'Enter 8-character bootstrap code',
      manualPlaceholder: 'XXXX-XXXX',
      manualSubmit: 'Open app to set up',
      manualInvalid: 'Please enter the 8-character bootstrap code'
    }
  };

  var state = { lang: 'zh', mode: 'none', code: '' };

  function detectLang() {
    var nav = (navigator.language || navigator.userLanguage || '').toLowerCase();
    return nav.indexOf('zh') === 0 ? 'zh' : 'en';
  }

  function byId(id) { return document.getElementById(id); }

  function setText(id, text) {
    var el = byId(id);
    if (el) { el.textContent = text; }
  }

  function formatCode(raw) {
    var compact = String(raw || '').replace(/[\s-]+/g, '').toUpperCase();
    if (compact.length === 8) {
      return compact.slice(0, 4) + '-' + compact.slice(4);
    }
    return compact || String(raw || '');
  }

  function parseParams() {
    var hash = (location.hash || '').replace(/^#/, '');
    if (hash) {
      var hp = new URLSearchParams(hash);
      var b = hp.get('b');
      if (b) { return { mode: 'bootstrap', code: b }; }
      var i = hp.get('i');
      if (i) { return { mode: 'invite', code: i }; }
    }
    var query = (location.search || '').replace(/^\?/, '');
    if (query) {
      var qp = new URLSearchParams(query);
      var qb = qp.get('b');
      if (qb) { return { mode: 'bootstrap', code: qb }; }
      var qi = qp.get('i');
      if (qi) { return { mode: 'invite', code: qi }; }
    }
    return { mode: 'none', code: '' };
  }

  function bootstrapDeepLink(origin, code) {
    return 'kimiapp://bootstrap?url=' + encodeURIComponent(origin) + '&token=' + encodeURIComponent(code);
  }

  function inviteDeepLink(origin, code) {
    return 'kimiapp://invite?url=' + encodeURIComponent(origin) + '&code=' + encodeURIComponent(code);
  }

  function fallbackCopy(text) {
    var ok = false;
    try {
      var ta = document.createElement('textarea');
      ta.value = text;
      ta.setAttribute('readonly', '');
      ta.style.position = 'fixed';
      ta.style.top = '-1000px';
      ta.style.left = '-1000px';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      ta.setSelectionRange(0, text.length);
      ok = document.execCommand('copy');
      document.body.removeChild(ta);
    } catch (e) {
      ok = false;
    }
    return ok;
  }

  function copyText(text) {
    if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
      return navigator.clipboard.writeText(text).then(
        function () { return true; },
        function () { return fallbackCopy(text); }
      );
    }
    return Promise.resolve(fallbackCopy(text));
  }

  function showToast(msg) {
    setText('toast', msg || '');
  }

  var toastTimer = 0;
  function flash(msg) {
    showToast(msg);
    if (toastTimer) { window.clearTimeout(toastTimer); }
    toastTimer = window.setTimeout(function () { showToast(''); }, 2400);
  }

  function currentOrigin() { return location.origin; }

  function copyValue(value, successKeyFn) {
    copyText(value).then(function (ok) {
      var t = TEXT[state.lang];
      flash(ok ? t[successKeyFn()] : t.copyFailed);
    });
  }

  function bindCopy(id, valueFn, successKeyFn) {
    var btn = byId(id);
    if (!btn) { return; }
    btn.addEventListener('click', function () {
      copyValue(valueFn(), successKeyFn);
    });
  }

  function applyTexts() {
    var t = TEXT[state.lang];
    document.documentElement.lang = state.lang === 'zh' ? 'zh-CN' : 'en';
    document.title = t.docTitle;
    setText('langToggle', t.toggle);
    setText('originLabel', t.originLabel);
    setText('copyOrigin', t.copyOrigin);
    setText('originText', currentOrigin());

    var codeBlock = byId('codeBlock');
    var inviteBlock = byId('inviteLinkBlock');
    var openApp = byId('openApp');
    var actions = byId('actions');
    var hint = byId('hint');
    var manual = byId('manualForm');
    var copyCodeBtn = byId('copyCode');
    var copyParamsBtn = byId('copyParams');
    var input = byId('manualInput');

    openApp.hidden = false;
    codeBlock.hidden = true;
    inviteBlock.hidden = true;
    actions.hidden = false;
    manual.hidden = true;
    hint.hidden = false;

    if (state.mode === 'bootstrap') {
      var display = formatCode(state.code);
      setText('title', t.bootstrapTitle);
      setText('subtitle', t.bootstrapSubtitle);
      setText('codeLabel', t.codeLabel);
      setText('codeValue', display);
      codeBlock.hidden = false;
      openApp.textContent = t.openBootstrap;
      openApp.setAttribute('href', bootstrapDeepLink(currentOrigin(), state.code));
      copyCodeBtn.textContent = t.copyCode;
      copyParamsBtn.textContent = t.copyParams;
      setText('hint', t.bootstrapHint);
    } else if (state.mode === 'invite') {
      var deep = inviteDeepLink(currentOrigin(), state.code);
      setText('title', t.inviteTitle);
      setText('subtitle', t.inviteSubtitle);
      setText('inviteLinkLabel', t.inviteLinkLabel);
      setText('inviteLinkText', deep);
      inviteBlock.hidden = false;
      openApp.textContent = t.openInvite;
      openApp.setAttribute('href', deep);
      copyCodeBtn.textContent = t.copyInvite;
      copyParamsBtn.textContent = t.openInvite;
      copyParamsBtn.hidden = true;
      setText('hint', t.inviteHint);
    } else {
      setText('title', t.idleTitle);
      setText('subtitle', t.idleSubtitle);
      openApp.hidden = true;
      actions.hidden = true;
      manual.hidden = false;
      setText('manualLabel', t.manualLabel);
      input.setAttribute('placeholder', t.manualPlaceholder);
      setText('manualSubmit', t.manualSubmit);
      setText('hint', t.idleHint);
    }
  }

  function applyMode() {
    var params = parseParams();
    state.mode = params.mode;
    state.code = params.code;
    var copyParamsBtn = byId('copyParams');
    if (copyParamsBtn) { copyParamsBtn.hidden = false; }
    showToast('');
    applyTexts();
  }

  byId('langToggle').addEventListener('click', function () {
    state.lang = state.lang === 'zh' ? 'en' : 'zh';
    applyTexts();
  });

  bindCopy('copyOrigin', function () { return currentOrigin(); }, function () { return 'copyOriginDone'; });
  bindCopy('copyCode', function () {
    return state.mode === 'invite'
      ? inviteDeepLink(currentOrigin(), state.code)
      : state.code;
  }, function () { return state.mode === 'invite' ? 'copyInviteDone' : 'copyCodeDone'; });
  bindCopy('copyParams', function () {
    return bootstrapDeepLink(currentOrigin(), state.code);
  }, function () { return 'copyParamsDone'; });

  byId('manualForm').addEventListener('submit', function (ev) {
    ev.preventDefault();
    var t = TEXT[state.lang];
    var raw = byId('manualInput').value || '';
    var compact = raw.replace(/[\s-]+/g, '').toUpperCase();
    if (compact.length !== 8) {
      flash(t.manualInvalid);
      return;
    }
    window.location.href = bootstrapDeepLink(currentOrigin(), compact);
  });

  window.addEventListener('hashchange', applyMode);

  state.lang = detectLang();
  applyMode();
})();
</script>
</body>
</html>
`

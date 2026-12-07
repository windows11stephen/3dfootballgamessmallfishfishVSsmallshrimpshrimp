/* 鱼虾足球游戏大战：离线提示、Service Worker 注册与浏览器安装入口
   安装按钮只在普通浏览器中显示；已安装的独立窗口和 WebView 壳内不显示。 */
(function () {
  var offlineTip = null;
  var deferredPrompt = null;

  function isInstalledOrEmbedded() {
    try {
      if (window.matchMedia && window.matchMedia('(display-mode: standalone)').matches) return true;
      if (window.matchMedia && window.matchMedia('(display-mode: window-controls-overlay)').matches) return true;
    } catch (e) {}
    if (window.navigator.standalone === true) return true;
    if (window.chrome && window.chrome.webview) return true;
    return false;
  }

  function refreshInstallButton() {
    var btn = document.getElementById('btn-install');
    if (!btn) return;
    btn.hidden = isInstalledOrEmbedded();
  }

  function installHelpText() {
    var ua = navigator.userAgent || '';
    if (/HarmonyOS|OpenHarmony|ArkWeb/i.test(ua)) {
      return '华为浏览器：点右下角菜单 → “添加到桌面”或“安装应用”。';
    }
    if (/iPhone|iPad|iPod/i.test(ua) && !/CriOS|FxiOS|EdgiOS/i.test(ua)) {
      return 'Safari：点浏览器底部的分享按钮，再选“添加到主屏幕”。';
    }
    if (/Android/i.test(ua)) {
      return 'Chrome / Edge：点右上角 ⋮，选“安装应用”或“添加到主屏幕”。';
    }
    if (/Firefox/i.test(ua)) {
      return 'Firefox 桌面版不支持安装此网页，请用 Edge 或 Chrome 打开。';
    }
    return 'Chrome / Edge：点地址栏右侧的安装图标，或打开 ⋮ 菜单 → “应用” → “安装此站点”。';
  }

  function showInstallHelp() {
    var old = document.getElementById('install-help');
    if (old) {
      old.style.display = 'flex';
      return;
    }

    var overlay = document.createElement('div');
    overlay.id = 'install-help';
    overlay.setAttribute('role', 'dialog');
    overlay.setAttribute('aria-modal', 'true');
    overlay.style.cssText = [
      'position:fixed', 'inset:0', 'z-index:120', 'display:flex',
      'align-items:center', 'justify-content:center', 'padding:20px',
      'background:rgba(0,0,0,.74)'
    ].join(';');

    var box = document.createElement('div');
    box.style.cssText = [
      'width:min(430px,92vw)', 'padding:24px 22px', 'border-radius:20px',
      'background:linear-gradient(180deg,rgba(18,22,38,.99),rgba(6,10,18,.99))',
      'border:1px solid rgba(255,210,90,.45)', 'box-shadow:0 24px 70px rgba(0,0,0,.75)',
      'color:#f4f7ff', 'text-align:center', 'font-family:inherit'
    ].join(';');

    var title = document.createElement('h3');
    title.textContent = '📲 安装到本机';
    title.style.cssText = 'margin:0 0 10px;font-size:22px;color:#ffe7a0;letter-spacing:1px';

    var desc = document.createElement('p');
    desc.textContent = installHelpText();
    desc.style.cssText = 'margin:0 0 10px;font-size:14px;line-height:1.7;color:#dbe7ff';

    var hint = document.createElement('p');
    hint.textContent = '安装后从桌面或开始菜单启动，可全屏离线玩；联机仍需要网络。';
    hint.style.cssText = 'margin:0 0 18px;font-size:12px;line-height:1.6;color:#9fb4d8';

    var close = document.createElement('button');
    close.type = 'button';
    close.textContent = '知道了';
    close.style.cssText = [
      'padding:10px 22px', 'border-radius:999px', 'border:1px solid rgba(255,210,90,.55)',
      'background:rgba(255,210,90,.14)', 'color:#ffe9a8', 'font-size:14px',
      'font-weight:700', 'cursor:pointer'
    ].join(';');
    close.onclick = function () { overlay.style.display = 'none'; };

    box.appendChild(title);
    box.appendChild(desc);
    box.appendChild(hint);
    box.appendChild(close);
    overlay.appendChild(box);
    document.body.appendChild(overlay);

    overlay.addEventListener('click', function (e) {
      if (e.target === overlay) overlay.style.display = 'none';
    });
  }

  // 安装逻辑统一由 index.html 里的「安装到本机」模块处理（原生弹窗 + 分平台步骤）。
  // 这里只在页面没有自带实现时兜底，避免两个 installGame/beforeinstallprompt 互相覆盖。
  if (!window.installGame) {
    function installGame() {
      if (deferredPrompt) {
        var promptEvent = deferredPrompt;
        deferredPrompt = null;
        promptEvent.prompt();
        if (promptEvent.userChoice && promptEvent.userChoice.then) {
          promptEvent.userChoice.then(function () { refreshInstallButton(); });
        }
        return;
      }
      showInstallHelp();
    }

    window.installGame = installGame;

    window.addEventListener('beforeinstallprompt', function (e) {
      e.preventDefault();
      deferredPrompt = e;
      refreshInstallButton();
    });

    window.addEventListener('appinstalled', function () {
      deferredPrompt = null;
      refreshInstallButton();
    });
  }

  function updateOfflineTip() {
    if (!offlineTip) return;
    offlineTip.style.display = navigator.onLine ? 'none' : 'block';
  }

  function ensureOfflineTip() {
    if (offlineTip) return;
    offlineTip = document.getElementById('offline-tip');
    if (!offlineTip) {
      offlineTip = document.createElement('div');
      offlineTip.id = 'offline-tip';
      offlineTip.setAttribute('role', 'status');
      offlineTip.setAttribute('aria-live', 'polite');
      offlineTip.textContent = '离线模式 · 单机可玩，联机暂不可用';
      offlineTip.style.cssText = [
        'position:fixed', 'left:50%', 'bottom:calc(18px + env(safe-area-inset-bottom, 0px))',
        'transform:translateX(-50%)', 'z-index:95', 'display:none',
        'padding:8px 14px', 'border-radius:999px', 'pointer-events:none',
        'background:rgba(227,6,19,.92)', 'color:#fff', 'font-size:12px',
        'font-weight:700', 'white-space:nowrap', 'box-shadow:0 6px 20px rgba(0,0,0,.35)'
      ].join(';');
      document.body.appendChild(offlineTip);
    }
    updateOfflineTip();
  }

  function initialize() {
    ensureOfflineTip();
    refreshInstallButton();
    window.addEventListener('online', updateOfflineTip);
    window.addEventListener('offline', updateOfflineTip);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initialize);
  } else {
    initialize();
  }

  if ('serviceWorker' in navigator) {
    window.addEventListener('load', function () {
      navigator.serviceWorker.register('./sw.js', { scope: './' }).catch(function (err) {
        console.warn('[PWA] Service worker 注册失败', err);
      });
    });
  }
})();

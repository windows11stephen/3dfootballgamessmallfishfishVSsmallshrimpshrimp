/* 鱼虾足球游戏大战：离线提示与 Service Worker 注册
   商店版本不提供应用内安装入口，安装统一通过 Microsoft Store。 */
(function () {
  var offlineTip = null;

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

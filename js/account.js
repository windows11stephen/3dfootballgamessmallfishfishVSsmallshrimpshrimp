/* ============================================================
   鱼虾足球 · 设备码 / 好友 / 聊天（V1.0.6）
   零服务器：复用 js/online.js 暴露的公共 MQTT 连接。
   - 设备码：私密，用于同一个人的多台设备合并“最高进度”
   - 好友码：公开，用于加好友 / 在线状态 / 聊天
   - 进度合并逐项取最高，不整份覆盖
   ============================================================ */
(function(){
  'use strict';

  var K = {
    acct: 'zhuj_account_code_v1',
    friend: 'zhuj_friend_code_v1',
    device: 'zhuj_device_id_v1',
    friends: 'zhuj_friends_v1',
    chats: 'zhuj_friend_chats_v1',
    lastSync: 'zhuj_account_last_sync_v1'
  };
  var ACCT_TOPIC = 'zhujcup2026/acct/';
  var DM_TOPIC = 'zhujcup2026/dm/';
  var PRES_TOPIC = 'zhujcup2026/friend/';
  var MAX_TEXT = 120;
  var MAX_FRIENDS = 40;
  var MAX_MSGS = 80;
  var MAX_AUDIO = 180000; // data URL 字符数，约 6~8 秒语音
  var UPG_KEYS = ['shoot', 'speed', 'stamina'];
  var FORM_SLOTS = ['c1', 'c2', 'c3'];
  var ROLES = ['GK', 'DF', 'MF', 'ST'];
  var TEST = /(?:\?|&)acct_test=1(?:&|$)/.test(location.search || '');

  var S = {
    acct: '', fc: '', dev: '',
    mq: null, connected: false, connecting: false, connectPromise: null, brokerKind: '',
    reconnectTimer: 0, reconnectDelay: 6000,
    remote: {}, pullCode: '', pullMap: {}, pullTimer: 0, liveTimer: 0,
    friends: [], chats: {}, sel: '', panelOpen: false,
    lastHash: '', pushTimer: 0, lastSync: 0, lastSend: 0,
    pendingBind: null, pendingMerge: null, toastTimer: 0,
    presenceTimer: 0, tickTimer: 0, applying: false, reloading: false,
    voiceRec: null, voiceStream: null, booted: false, outbox: []
  };

  // ---------------- 小工具 ----------------
  function el(id){ return document.getElementById(id); }
  function lsGet(k, d){
    try { var v = localStorage.getItem(k); return v == null ? d : v; } catch(_){ return d; }
  }
  function lsSet(k, v){
    try { localStorage.setItem(k, String(v)); return true; } catch(_){ return false; }
  }
  function jsonGet(k, d){
    try { var v = JSON.parse(localStorage.getItem(k) || 'null'); return v == null ? d : v; } catch(_){ return d; }
  }
  function jsonSet(k, v){
    try { localStorage.setItem(k, JSON.stringify(v)); return true; } catch(_){ return false; }
  }
  function parseJson(s){
    try { return JSON.parse(String(s || '')); } catch(_){ return null; }
  }
  function esc(s){
    return String(s == null ? '' : s).replace(/[<>&"']/g, function(c){
      return c === '<' ? '&lt;' : c === '>' ? '&gt;' : c === '&' ? '&amp;' : c === '"' ? '&quot;' : '&#39;';
    });
  }
  function cleanNick(raw){
    var n = String(raw == null ? '' : raw);
    try { n = n.normalize('NFKC'); } catch(_){}
    n = n.replace(/[\u0000-\u001f\u007f\u200b-\u200f\u202a-\u202e]/g, '')
         .replace(/[<>&"']/g, '')
         .replace(/https?:\/\/|www\./ig, '')
         .replace(/[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/ig, '')
         .replace(/\d{6,}/g, '')
         .replace(/\s+/g, ' ')
         .trim()
         .slice(0, 10);
    return n || '鱼虾玩家';
  }
  function cleanChat(raw){
    var t = String(raw == null ? '' : raw);
    t = t.replace(/[\u0000-\u001f\u007f\u200b-\u200f\u202a-\u202e]/g, ' ')
         .replace(/[<>&"'`]/g, '')
         .replace(/\s+/g, ' ')
         .trim()
         .slice(0, MAX_TEXT);
    return t;
  }
  function cleanAudio(raw){
    if (typeof raw !== 'string' || !raw || raw.length > MAX_AUDIO) return '';
    if (!/^data:audio\/[a-z0-9.+-]+(?:;[a-z0-9=.+-]+)*;base64,[A-Za-z0-9+/=]+$/i.test(raw)) return '';
    return raw;
  }
  function int(v, min, max, d){
    v = Number(v);
    if (!isFinite(v)) return d;
    v = Math.round(v);
    return Math.max(min, Math.min(max, v));
  }
  function clampNum(v, min, max, d){
    v = Number(v);
    if (!isFinite(v)) return d;
    return Math.max(min, Math.min(max, Math.round(v * 100) / 100));
  }

  // ---------------- 设备码 / 好友码 ----------------
  var ALPHA = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  function randCode(n){
    var out = '', arr = null;
    try {
      if (window.crypto && window.crypto.getRandomValues) {
        arr = new Uint8Array(n);
        window.crypto.getRandomValues(arr);
      }
    } catch(_){}
    for (var i = 0; i < n; i++) {
      var v = arr ? arr[i] : Math.floor(Math.random() * 256);
      out += ALPHA.charAt(v % ALPHA.length);
    }
    return out;
  }
  function digits(s){ return String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, ''); }
  function accountFrom(s){
    var d = digits(s);
    if (d.length === 14 && d.slice(0, 2) === 'FS') d = d.slice(2);
    if (d.length !== 12) return '';
    return 'FS-' + d.slice(0, 4) + '-' + d.slice(4, 8) + '-' + d.slice(8, 12);
  }
  function friendFrom(s){
    var d = digits(s);
    if (d.length === 10 && d.slice(0, 2) === 'FS') d = d.slice(2);
    if (d.length !== 8) return '';
    return 'FS-' + d.slice(0, 4) + '-' + d.slice(4, 8);
  }
  function acctKey(s){ var a = accountFrom(s); return a ? a.slice(3).replace(/-/g, '') : ''; }
  function friendKey(s){ var f = friendFrom(s); return f ? f.slice(3).replace(/-/g, '') : ''; }
  function isSelfFriend(code){ return friendKey(code) === friendKey(S.fc); }

  function ensureIdentity(){
    var a = accountFrom(lsGet(K.acct, ''));
    var f = friendFrom(lsGet(K.friend, ''));
    var d = digits(lsGet(K.device, ''));
    if (!a) { a = accountFrom(randCode(12)); lsSet(K.acct, a); }
    if (!f) { f = friendFrom(randCode(8)); lsSet(K.friend, f); }
    if (!/^[A-Z0-9]{6,10}$/.test(d)) { d = randCode(8); lsSet(K.device, d); }
    S.acct = a; S.fc = f; S.dev = d;
  }

  // ---------------- 本地进度档案 ----------------
  function cleanUpg(src){
    var out = {};
    if (!src || typeof src !== 'object') return out;
    for (var i = 0; i < 11; i++) {
      var row = src[i] || src[String(i)];
      if (!row || typeof row !== 'object') continue;
      var o = {};
      for (var j = 0; j < UPG_KEYS.length; j++) {
        var k = UPG_KEYS[j], n = int(row[k], 0, 4, 0);
        if (n > 0) o[k] = n;
      }
      if (Object.keys(o).length) out[i] = o;
    }
    return out;
  }
  function cleanForms(src){
    var out = {};
    if (!src || typeof src !== 'object') return out;
    for (var s = 0; s < FORM_SLOTS.length; s++) {
      var slot = FORM_SLOTS[s], arr = src[slot], rows = [];
      if (!Array.isArray(arr) || arr.length !== 11) continue;
      var ok = true;
      for (var i = 0; i < 11; i++) {
        var p = arr[i];
        if (!Array.isArray(p) || p.length < 2) { ok = false; break; }
        var x = clampNum(p[0], -100, 100, NaN), z = clampNum(p[1], -100, 100, NaN);
        if (!isFinite(x) || !isFinite(z)) { ok = false; break; }
        var role = ROLES.indexOf(String(p[2] || '')) >= 0 ? String(p[2]) : 'MF';
        rows.push([x, z, role]);
      }
      if (ok) out[slot] = rows;
    }
    return out;
  }
  function cleanLevel(src){
    src = src && typeof src === 'object' ? src : {};
    var cleared = [], seen = {};
    if (Array.isArray(src.cleared)) {
      for (var i = 0; i < src.cleared.length; i++) {
        var n = int(src.cleared[i], 1, 100, 0);
        if (n && !seen[n]) { seen[n] = 1; cleared.push(n); }
      }
    }
    cleared.sort(function(a, b){ return a - b; });
    var skin = ['default', 'ocean', 'gold'].indexOf(String(src.skin || '')) >= 0 ? String(src.skin) : 'default';
    return { cleared: cleared, skin: skin, skin50: !!src.skin50, gold: !!src.gold };
  }
  function cleanFormation(v){
    v = String(v || '').trim();
    return ['433', '442', 'press', 'c1', 'c2', 'c3'].indexOf(v) >= 0 ? v : '433';
  }
  function nick(){
    var n = '';
    try {
      var e = el('net-nick');
      if (e && e.value) n = e.value;
      if (!n) n = localStorage.getItem('zhuj_rank_nick') || '';
    } catch(_){}
    return cleanNick(n);
  }
  function localProfile(){
    return {
      v: 1,
      coins: int(lsGet('zhuj_fish_coins_v1', 0), 0, 100000000, 0),
      upg: cleanUpg(jsonGet('zhuj_player_upg_v1', {})),
      forms: cleanForms(jsonGet('zhuj_custom_form_v1', {})),
      formation: cleanFormation(lsGet('zhuj_formation_v1', '433')),
      level: cleanLevel(jsonGet('zhuj_level_progress_v1', {})),
      rankId: String(lsGet('zhuj_rank_id', '')).slice(0, 32),
      keeperRankId: String(lsGet('zhuj_keeper_rank_id', '')).slice(0, 32),
      nick: nick(),
      fc: S.fc,
      updatedAt: 0
    };
  }
  function emptyProfile(){
    return {
      v: 1, coins: 0, upg: {}, forms: {}, formation: '433',
      level: { cleared: [], skin: 'default', skin50: false, gold: false },
      rankId: '', keeperRankId: '', nick: '', fc: '', updatedAt: 0
    };
  }
  function normalizeProfile(src, ts){
    if (!src || typeof src !== 'object') return null;
    var p = emptyProfile();
    p.coins = int(src.coins, 0, 100000000, 0);
    p.upg = cleanUpg(src.upg);
    p.forms = cleanForms(src.forms);
    p.formation = cleanFormation(src.formation);
    p.level = cleanLevel(src.level);
    p.rankId = String(src.rankId || '').slice(0, 32);
    p.keeperRankId = String(src.keeperRankId || '').slice(0, 32);
    p.nick = cleanNick(src.nick);
    p.fc = friendFrom(src.fc);
    p.updatedAt = Number(ts || src.updatedAt || 0) || 0;
    return p;
  }
  function normalizeRemote(data){
    if (!data || typeof data !== 'object') return null;
    var p = data.p && typeof data.p === 'object' ? data.p : data;
    return normalizeProfile(p, Number(data.updatedAt || p.updatedAt || 0));
  }

  function skinRank(v){ return v === 'gold' ? 3 : v === 'ocean' ? 2 : 1; }
  function mergeProfiles(list){
    var out = emptyProfile(), formAt = {}, formSource = {}, formationAt = -1;
    list = Array.isArray(list) ? list : [];
    for (var n = 0; n < list.length; n++) {
      var p = list[n];
      if (!p || typeof p !== 'object') continue;
      out.coins = Math.max(out.coins, int(p.coins, 0, 100000000, 0));
      var upg = cleanUpg(p.upg);
      for (var i = 0; i < 11; i++) {
        var row = upg[i];
        if (!row) continue;
        var dst = out.upg[i] || (out.upg[i] = {});
        for (var k = 0; k < UPG_KEYS.length; k++) {
          var key = UPG_KEYS[k];
          dst[key] = Math.max(dst[key] || 0, int(row[key], 0, 4, 0));
        }
      }
      var forms = cleanForms(p.forms);
      for (var s = 0; s < FORM_SLOTS.length; s++) {
        var slot = FORM_SLOTS[s];
        if (!forms[slot]) continue;
        var at = Number(p.updatedAt || 0);
        if (!out.forms[slot] || at > (formAt[slot] || 0)) {
          out.forms[slot] = forms[slot];
          formAt[slot] = at;
          formSource[slot] = n;
        }
      }
      var lv = cleanLevel(p.level);
      for (var c = 0; c < lv.cleared.length; c++) {
        if (out.level.cleared.indexOf(lv.cleared[c]) < 0) out.level.cleared.push(lv.cleared[c]);
      }
      if (skinRank(lv.skin) > skinRank(out.level.skin)) out.level.skin = lv.skin;
      out.level.skin50 = out.level.skin50 || lv.skin50;
      out.level.gold = out.level.gold || lv.gold;
      if (p.formation && (formationAt < 0 || Number(p.updatedAt || 0) > formationAt)) {
        out.formation = cleanFormation(p.formation);
        formationAt = Number(p.updatedAt || 0);
      }
      if (!out.rankId && p.rankId) out.rankId = String(p.rankId).slice(0, 32);
      if (!out.keeperRankId && p.keeperRankId) out.keeperRankId = String(p.keeperRankId).slice(0, 32);
      if (!out.nick && p.nick) out.nick = cleanNick(p.nick);
      if (!out.fc && p.fc) out.fc = friendFrom(p.fc);
      out.updatedAt = Math.max(Number(out.updatedAt || 0), Number(p.updatedAt || 0));
    }
    out.level.cleared.sort(function(a, b){ return a - b; });
    return out;
  }
  function stats(p){
    p = p || localProfile();
    var upg = 0;
    for (var i = 0; i < 11; i++) {
      var row = p.upg && p.upg[i];
      if (!row) continue;
      for (var k = 0; k < UPG_KEYS.length; k++) upg += int(row[UPG_KEYS[k]], 0, 4, 0);
    }
    return {
      coins: int(p.coins, 0, 100000000, 0),
      upg: upg,
      levels: (p.level && p.level.cleared ? p.level.cleared.length : 0),
      forms: p.forms ? Object.keys(p.forms).length : 0
    };
  }
  function profileHash(p){
    p = p || localProfile();
    return JSON.stringify([
      p.coins, p.upg, p.forms, p.formation,
      p.level && p.level.cleared, p.level && p.level.skin,
      !! (p.level && p.level.skin50), !! (p.level && p.level.gold),
      p.rankId || '', p.keeperRankId || '', p.nick || ''
    ]);
  }
  function better(merged, local){
    if (!merged) return false;
    var a = stats(merged), b = stats(local);
    if (a.coins > b.coins || a.upg > b.upg || a.levels > b.levels) return true;
    // 阵型/已有自定义槽不因“另一台也存过”就自动覆盖本机；只补本机没有的槽。
    if (Object.keys(merged.forms || {}).length > Object.keys(local.forms || {}).length) return true;
    if (skinRank(merged.level.skin) > skinRank(local.level.skin)) return true;
    if ((merged.level.skin50 && !local.level.skin50) || (merged.level.gold && !local.level.gold)) return true;
    if ((merged.rankId && !local.rankId) || (merged.keeperRankId && !local.keeperRankId)) return true;
    return false;
  }
  function applyProfile(p){
    if (!p) return false;
    var safe = normalizeProfile(p, p.updatedAt);
    if (!safe) return false;
    lsSet('zhuj_fish_coins_v1', safe.coins);
    jsonSet('zhuj_player_upg_v1', safe.upg);
    jsonSet('zhuj_custom_form_v1', safe.forms);
    lsSet('zhuj_formation_v1', cleanFormation(safe.formation));
    jsonSet('zhuj_level_progress_v1', safe.level);
    if (safe.rankId) lsSet('zhuj_rank_id', safe.rankId);
    if (safe.keeperRankId) lsSet('zhuj_keeper_rank_id', safe.keeperRankId);
    S.lastHash = profileHash(localProfile());
    return true;
  }

  // ---------------- 公共 MQTT ----------------
  function mqApi(){ return window.ZHUJ_MQTT || null; }
  function setNetStatus(msg, bad){
    var e = el('acct-status');
    if (e) {
      e.textContent = msg || '';
      e.style.color = bad ? '#ff9d9d' : '#9fc6e8';
    }
  }
  function setChatStatus(msg, bad){
    var e = el('chat-status');
    if (e) {
      e.textContent = msg || '';
      e.style.color = bad ? '#ff9d9d' : '#7f9bb5';
    }
  }
  function toast(msg, ms){
    var e = el('social-toast');
    if (!e) return;
    e.textContent = String(msg || '');
    e.classList.remove('hidden');
    clearTimeout(S.toastTimer);
    S.toastTimer = setTimeout(function(){ e.classList.add('hidden'); }, ms || 2600);
  }
  function sub(topic){
    if (!S.connected || !S.mq || !topic) return;
    try { S.mq.subscribe(topic); } catch(_){}
  }
  function subscribeAll(){
    if (!S.connected) return;
    if (S.acct) sub(ACCT_TOPIC + acctKey(S.acct) + '/dev/+');
    if (S.acct) sub(ACCT_TOPIC + acctKey(S.acct) + '/req');
    if (S.fc) sub(DM_TOPIC + friendKey(S.fc) + '/+');
    for (var i = 0; i < S.friends.length; i++) {
      if (S.friends[i] && S.friends[i].code) sub(PRES_TOPIC + friendKey(S.friends[i].code) + '/p');
    }
  }
  function closeMq(){
    try { if (S.mq) S.mq.close(); } catch(_){}
    S.mq = null; S.connected = false;
  }
  function connect(){
    if (TEST) return Promise.reject(new Error('测试模式不联网'));
    if (S.connected && S.mq) return Promise.resolve(S.mq);
    if (S.connectPromise) return S.connectPromise;
    var api = mqApi();
    if (!api || !api.MiniMQTT || !api.BROKERS || !api.BROKERS.length) {
      setNetStatus('同步服务未就绪（online.js 还没加载）', true);
      return Promise.reject(new Error('mqtt 不可用'));
    }
    S.connecting = true;
    setNetStatus('正在连接公共同步服务…');
    var list = (api.ACCOUNT_BROKERS && api.ACCOUNT_BROKERS.length) ? api.ACCOUNT_BROKERS : api.BROKERS.map(function(u){ return { url: u }; });
    S.connectPromise = new Promise(function(resolve, reject){
      var settled = false;
      function done(err, mq, item){
        if (settled) return;
        settled = true;
        S.connecting = false;
        S.connectPromise = null;
        if (err) {
          S.connected = false; S.brokerKind = '';
          setNetStatus('同步服务连不上；游戏仍可离线玩，稍后会自动重试', true);
          scheduleReconnect();
          reject(err);
          return;
        }
        S.mq = mq; S.connected = true; S.reconnectDelay = 6000;
        S.brokerKind = item && item.kind ? item.kind : 'retained';
        mq.onmsg = onMq;
        mq.onclose = function(){
          if (S.mq !== mq) return;
          S.connected = false; S.mq = null; S.brokerKind = '';
          setNetStatus('同步服务断开了，正在重连…', true);
          updateBadge();
          scheduleReconnect();
        };
        subscribeAll();
        publishPresence(true);
        setNetStatus(item && item.kind === 'live' ? '已连接实时同步：另一台设备在线时才能拉取' : '已连接公共同步服务');
        resolve(mq);
      }
      function attempt(i){
        if (settled) return;
        if (i >= list.length) { done(new Error('全部同步节点连接失败')); return; }
        var item = list[i], mq;
        try { mq = new api.MiniMQTT(item.url, 'zhujacct' + randCode(7), item.user || '', item.pass || ''); }
        catch(_){ attempt(i + 1); return; }
        mq.connect(i === 0 ? 8000 : 7000).then(function(){ done(null, mq, item); }).catch(function(){
          try { mq.close(); } catch(_){}
          attempt(i + 1);
        });
      }
      attempt(0);
      setTimeout(function(){ if (!settled) done(new Error('连接超时')); }, 16000);
    });
    return S.connectPromise;
  }
  function scheduleReconnect(){
    if (TEST || S.reconnectTimer) return;
    S.reconnectTimer = setTimeout(function(){
      S.reconnectTimer = 0;
      connect().then(function(){
        initialSync();
      }).catch(function(){
        S.reconnectDelay = Math.min(30000, Math.round(S.reconnectDelay * 1.8));
        scheduleReconnect();
      });
    }, S.reconnectDelay);
  }
  function ensureConnected(){
    if (S.connected && S.mq) return Promise.resolve(S.mq);
    return connect();
  }

  function onMq(topic, payload){
    if (!topic) return;
    if (topic.indexOf(ACCT_TOPIC) === 0) {
      var rest = topic.slice(ACCT_TOPIC.length).split('/');
      var code0 = accountFrom(rest[0]);
      if (!code0) return;
      // 实时同步兜底：没有 retained 的 broker 上，另一台设备在线时回应请求
      if (rest.length === 2 && rest[1] === 'req') {
        if (code0 !== S.acct) return;
        var req = parseJson(payload);
        if (req && req.type === 'syncReq' && req.deviceId !== S.dev) pushProfile(true);
        return;
      }
      if (rest.length !== 3 || rest[1] !== 'dev') return;
      var code = code0;
      if (!code) return;
      var mine = code === S.acct, pulling = code === S.pullCode;
      if (!mine && !pulling) return;
      var data = parseJson(payload);
      var p = normalizeRemote(data);
      if (!p) return;
      var devId = String(rest[2] || '').slice(0, 24);
      if (!/^[A-Za-z0-9_-]{6,24}$/.test(devId)) return;
      if (mine && devId === S.dev) return; // 自己的旧档案不参与合并
      S.remote[devId] = p;
      if (pulling) S.pullMap[devId] = p;
      if (mine) {
        clearTimeout(S.liveTimer);
        S.liveTimer = setTimeout(function(){ liveMerge(); }, 1800);
      }
      if (S.panelOpen) renderAccountStats();
      return;
    }
    if (topic.indexOf(PRES_TOPIC) === 0 && /\/p$/.test(topic)) {
      var fc = friendFrom(topic.slice(PRES_TOPIC.length, -2));
      if (!fc) return;
      var pd = parseJson(payload);
      if (!pd || typeof pd !== 'object') return;
      var f = findFriend(fc);
      if (!f) return;
      if (pd.n) f.name = cleanNick(pd.n) || f.name;
      var t = Number(pd.t || 0) || 0;
      f.lastSeen = t || Date.now();
      f.online = pd.on !== false && (Date.now() - f.lastSeen < 75000);
      saveFriends();
      if (S.panelOpen) renderFriends();
      updateBadge();
      return;
    }
    if (topic.indexOf(DM_TOPIC) === 0) {
      var dp = topic.slice(DM_TOPIC.length).split('/');
      if (dp.length !== 2) return;
      var to = friendFrom(dp[0]), from = friendFrom(dp[1]);
      if (!to || !from || friendKey(to) !== friendKey(S.fc)) return;
      var msg = parseJson(payload);
      if (!msg) return;
      handleDm(from, msg);
    }
  }

  // ---------------- 档案同步 ----------------
  function pullProfilesFor(code, ms, cb, request){
    code = accountFrom(code);
    if (!code) { cb([]); return; }
    var key = acctKey(code);
    if (!S.connected || !S.mq) { cb([]); return; }
    S.pullCode = code; S.pullMap = {};
    sub(ACCT_TOPIC + key + '/dev/+');
    if (request) {
      try {
        S.mq.publish(ACCT_TOPIC + key + '/req', JSON.stringify({ v: 1, type: 'syncReq', deviceId: S.dev }), false);
      } catch(_){}
    }
    clearTimeout(S.pullTimer);
    S.pullTimer = setTimeout(function(){
      var list = [];
      for (var k in S.pullMap) if (Object.prototype.hasOwnProperty.call(S.pullMap, k)) list.push(S.pullMap[k]);
      if (S.pullCode === S.acct) {
        for (var rk in S.remote) if (Object.prototype.hasOwnProperty.call(S.remote, rk) && !S.pullMap[rk]) list.push(S.remote[rk]);
      }
      S.pullCode = ''; S.pullMap = {};
      cb(list);
    }, ms || 2600);
  }
  function initialSync(){
    if (!S.connected || TEST || S.applying || S.reloading) return;
    setNetStatus('正在读取云端档案…');
    pullProfilesFor(S.acct, 2600, function(list){
      var local = localProfile();
      if (!list.length) {
        pushProfile(true);
        setNetStatus(S.brokerKind === 'live' ? '当前是实时同步：另一台设备不在线，等它上线后会自动拉取' : '已连接；本机档案已上传');
        renderAccountStats();
        return;
      }
      var merged = mergeProfiles([local].concat(list));
      renderAccountStats();
      if (better(merged, local)) {
        if (canAutoApply()) {
          applyAndReload(merged, '云端有更高进度，正在合并…');
        } else {
          S.pendingMerge = merged;
          setNetStatus('云端有更高进度；本局结束后回主菜单会合并', false);
          toast('云端有更高进度，回主菜单后可合并');
        }
      } else {
        pushProfile(true);
        setNetStatus('云端和本机已是最新');
      }
    }, S.brokerKind === 'live');
  }
  function liveMerge(){
    if (!S.connected || S.applying || S.reloading) return;
    var local = localProfile();
    var remotes = Object.keys(S.remote).map(function(k){ return S.remote[k]; });
    if (!remotes.length) return;
    var merged = mergeProfiles([local].concat(remotes));
    if (better(merged, local)) {
      if (canAutoApply()) applyAndReload(merged, '另一台设备的进度更高，正在合并…');
      else { S.pendingMerge = merged; toast('另一台设备有更高进度，回主菜单后可合并'); }
    }
  }
  function canAutoApply(){
    if (S.applying || S.reloading) return false;
    var g = null;
    try { g = (typeof G !== 'undefined') ? G : (window.G || null); } catch(_){ g = window.G || null; }
    return !g || !g.state || g.state === 'menu';
  }
  function applyAndReload(p, msg){
    if (S.applying || S.reloading) return;
    S.applying = true;
    applyProfile(p);
    S.pendingMerge = null;
    setNetStatus(msg || '已合并，正在刷新…');
    toast(msg || '已合并，正在刷新…', 1800);
    S.reloading = true;
    setTimeout(function(){ location.reload(); }, 650);
  }
  function pushProfile(force){
    if (!S.connected || !S.mq || !S.acct) return false;
    var p = localProfile();
    var h = profileHash(p);
    if (!force && h === S.lastHash) return false;
    var payload = { v: 1, deviceId: S.dev, updatedAt: Date.now(), p: p };
    try {
      S.mq.publish(ACCT_TOPIC + acctKey(S.acct) + '/dev/' + S.dev, JSON.stringify(payload), true);
    } catch(_){ return false; }
    S.lastHash = h; S.lastSync = Date.now(); lsSet(K.lastSync, String(S.lastSync));
    return true;
  }
  function watchLocal(){
    if (!S.booted) return;
    var h = profileHash(localProfile());
    if (h !== S.lastHash) {
      clearTimeout(S.pushTimer);
      S.pushTimer = setTimeout(function(){ pushProfile(false); }, 1600);
    }
    // 等本局结束再应用待合并档案
    if (S.pendingMerge && canAutoApply()) {
      var p = S.pendingMerge; S.pendingMerge = null;
      applyAndReload(p, '已合并云端更高进度…');
    }
  }

  // ---------------- 好友 / 在线状态 ----------------
  function getFriends(){ return Array.isArray(S.friends) ? S.friends : []; }
  function saveFriends(){ jsonSet(K.friends, S.friends); }
  function loadFriends(){
    var arr = jsonGet(K.friends, []);
    S.friends = [];
    if (!Array.isArray(arr)) return;
    for (var i = 0; i < arr.length && S.friends.length < MAX_FRIENDS; i++) {
      var f = arr[i];
      if (!f || typeof f !== 'object') continue;
      var code = friendFrom(f.code);
      if (!code || isSelfFriend(code)) continue;
      if (S.friends.some(function(x){ return friendKey(x.code) === friendKey(code); })) continue;
      S.friends.push({
        code: code,
        name: cleanNick(f.name || ('玩家 ' + code.slice(-4))),
        addedAt: Number(f.addedAt || 0) || Date.now(),
        lastSeen: Number(f.lastSeen || 0) || 0,
        online: false,
        stranger: !!f.stranger
      });
    }
    saveFriends();
  }
  function findFriend(code){
    var key = friendKey(code);
    if (!key) return null;
    for (var i = 0; i < S.friends.length; i++) if (friendKey(S.friends[i].code) === key) return S.friends[i];
    return null;
  }
  function online(f){
    return !!(f && f.online && f.lastSeen && (Date.now() - f.lastSeen < 75000));
  }
  function addFriend(raw, opt){
    var code = friendFrom(raw);
    if (!code) { setChatStatus('好友码格式不对，应该是 FS-XXXX-XXXX', true); return false; }
    if (isSelfFriend(code)) { setChatStatus('这是你自己的好友码', true); return false; }
    var f = findFriend(code);
    if (f) {
      f.stranger = false;
      if (opt && opt.name) f.name = cleanNick(opt.name) || f.name;
      saveFriends(); selectFriend(code);
      setChatStatus('已经是好友了');
      renderFriends();
      return true;
    }
    if (S.friends.length >= MAX_FRIENDS) { setChatStatus('好友满了（最多 40 个）', true); return false; }
    S.friends.push({
      code: code,
      name: cleanNick((opt && opt.name) || ('玩家 ' + code.slice(-4))),
      addedAt: Date.now(), lastSeen: 0, online: false, stranger: false
    });
    saveFriends();
    sub(PRES_TOPIC + friendKey(code) + '/p');
    selectFriend(code);
    setChatStatus('已添加好友；对方也加你后在线状态更可靠');
    renderFriends();
    return true;
  }
  function removeFriend(code){
    code = friendFrom(code);
    if (!code) return;
    if (!TEST && !window.confirm('删除好友 ' + code + '？聊天记录会保留在本机。')) return;
    S.friends = S.friends.filter(function(f){ return friendKey(f.code) !== friendKey(code); });
    if (friendKey(S.sel) === friendKey(code)) S.sel = '';
    saveFriends();
    renderFriends();
    renderChat();
    updateBadge();
    setChatStatus('已删除好友');
  }
  function addFriendFromInput(){
    var inp = el('friend-add-input');
    var v = inp ? inp.value : '';
    if (addFriend(v) && inp) inp.value = '';
  }
  function addSelectedStranger(){
    if (!S.sel) return;
    var f = findFriend(S.sel);
    if (!f) return;
    f.stranger = false;
    saveFriends();
    renderFriends();
    renderChat();
    setChatStatus('已加为好友');
  }
  function publishPresence(on){
    if (!S.connected || !S.mq || !S.fc) return;
    var payload = { v: 1, code: S.fc, n: nick(), t: Date.now(), on: !!on };
    try { S.mq.publish(PRES_TOPIC + friendKey(S.fc) + '/p', JSON.stringify(payload), true); } catch(_){}
  }

  // ---------------- 聊天 ----------------
  function getChat(code){
    var key = friendKey(code);
    if (!S.chats[key] || typeof S.chats[key] !== 'object') S.chats[key] = { messages: [], unread: 0 };
    if (!Array.isArray(S.chats[key].messages)) S.chats[key].messages = [];
    S.chats[key].unread = Number(S.chats[key].unread || 0);
    return S.chats[key];
  }
  function loadChats(){
    var obj = jsonGet(K.chats, {});
    S.chats = {};
    if (!obj || typeof obj !== 'object') return;
    for (var k in obj) {
      if (!Object.prototype.hasOwnProperty.call(obj, k)) continue;
      var key = digits(k);
      if (key.length !== 8) continue;
      var c = obj[k];
      if (!c || !Array.isArray(c.messages)) continue;
      var msgs = [];
      for (var i = 0; i < c.messages.length && msgs.length < MAX_MSGS; i++) {
        var m = c.messages[i];
        if (!m || typeof m !== 'object') continue;
        var txt = cleanChat(m.text);
        var aud = cleanAudio(m.audio);
        if (!txt && !aud) continue;
        msgs.push({
          id: String(m.id || '') || ('old' + i),
          from: friendFrom(m.from),
          text: txt,
          audio: aud,
          ts: Number(m.ts || 0) || 0,
          room: /^[A-Z0-9]{4}$/.test(String(m.room || '').toUpperCase()) ? String(m.room).toUpperCase() : '',
          mine: !!m.mine
        });
      }
      S.chats[key] = { messages: msgs, unread: int(c.unread, 0, 999, 0) };
      trimChatAudio(S.chats[key]);
    }
  }
  function saveChats(){ jsonSet(K.chats, S.chats); }
  function trimChatAudio(c){
    if (!c || !c.messages) return;
    var seen = 0;
    for (var i = c.messages.length - 1; i >= 0; i--) {
      if (!c.messages[i].audio) continue;
      seen++;
      if (seen > 10) c.messages[i].audio = '';
    }
  }
  function chatTotalUnread(){
    var n = 0;
    for (var k in S.chats) if (Object.prototype.hasOwnProperty.call(S.chats, k)) n += int(S.chats[k].unread, 0, 999, 0);
    return n;
  }
  function selectFriend(code){
    code = friendFrom(code);
    if (!code || !findFriend(code)) return;
    S.sel = code;
    var c = getChat(code);
    c.unread = 0;
    saveChats();
    renderFriends();
    renderChat();
    updateBadge();
  }
  function handleDm(from, msg){
    if (!msg || typeof msg !== 'object' || msg.v !== 1) return;
    var text = cleanChat(msg.t);
    var audio = cleanAudio(msg.a);
    if (!text && !audio) return;
    from = friendFrom(from);
    if (!from || isSelfFriend(from)) return;
    var f = findFriend(from);
    if (!f) {
      if (S.friends.length >= MAX_FRIENDS) return;
      f = {
        code: from, name: cleanNick(msg.n || ('玩家 ' + from.slice(-4))),
        addedAt: Date.now(), lastSeen: Date.now(), online: true, stranger: true
      };
      S.friends.push(f);
      saveFriends();
      sub(PRES_TOPIC + friendKey(from) + '/p');
      renderFriends();
    } else if (msg.n && f.stranger) {
      f.name = cleanNick(msg.n) || f.name;
      saveFriends();
    }
    var c = getChat(from);
    var id = String(msg.id || ('r' + Date.now().toString(36) + randCode(3)));
    for (var i = 0; i < c.messages.length; i++) if (c.messages[i].id === id) return;
    var room = /^[A-Z0-9]{4}$/.test(String(msg.room || '').toUpperCase()) ? String(msg.room).toUpperCase() : '';
    c.messages.push({
      id: id, from: from, text: text, audio: audio || '', ts: Number(msg.ts || 0) || Date.now(),
      room: room, mine: false
    });
    if (c.messages.length > MAX_MSGS) c.messages.splice(0, c.messages.length - MAX_MSGS);
    trimChatAudio(c);
    if (S.panelOpen && friendKey(S.sel) === friendKey(from)) c.unread = 0;
    else c.unread = int(c.unread, 0, 999, 0) + 1;
    saveChats();
    if (S.panelOpen && friendKey(S.sel) === friendKey(from)) renderChat();
    renderFriends();
    updateBadge();
    if (!S.panelOpen || friendKey(S.sel) !== friendKey(from)) {
      toast('好友消息 · ' + (f.name || from) + '：' + ((text || '🎤 语音消息').slice(0, 28)));
    }
  }
  function sendChat(text, room, audio){
    if (!S.sel) { setChatStatus('先在左边选一个好友', true); return false; }
    text = cleanChat(text);
    audio = cleanAudio(audio);
    if (!text && !audio) return false;
    if (!S.connected || !S.mq) { setChatStatus('同步服务未连接，消息没发出去', true); return false; }
    var now = Date.now();
    if (now - S.lastSend < 650) { setChatStatus('发得太快，缓一下', true); return false; }
    var id = 'm' + now.toString(36) + randCode(3);
    var payload = { v: 1, id: id, from: S.fc, n: nick(), t: text, ts: now };
    if (room) payload.room = String(room).toUpperCase();
    if (audio) payload.a = audio;
    try {
      S.mq.publish(DM_TOPIC + friendKey(S.sel) + '/' + friendKey(S.fc), JSON.stringify(payload), false);
    } catch(_) { setChatStatus('发送失败，稍后再试', true); return false; }
    var c = getChat(S.sel);
    c.messages.push({ id: id, from: S.fc, text: text, audio: audio || '', ts: now, room: room ? String(room).toUpperCase() : '', mine: true });
    if (c.messages.length > MAX_MSGS) c.messages.splice(0, c.messages.length - MAX_MSGS);
    trimChatAudio(c);
    c.unread = 0;
    saveChats();
    S.lastSend = now;
    renderChat();
    var ff = findFriend(S.sel);
    setChatStatus(ff && !online(ff) ? '已发送；对方离线，公共服务器不保证送达' : '已发送', !(ff && online(ff)));
    return true;
  }
  function sendChatFromInput(){
    var inp = el('chat-input');
    if (!inp) return;
    var text = inp.value;
    if (sendChat(text)) inp.value = '';
  }
  function setVoiceBtn(recording){
    var b = el('chat-voice');
    if (!b) return;
    b.textContent = recording ? '⏹' : '🎤';
    b.classList.toggle('recording', !!recording);
    b.title = recording ? '点击结束并发送' : '录一条语音';
  }
  function stopVoiceRecorder(sendIt){
    var vr = S.voiceRec;
    if (!vr) return;
    clearTimeout(vr.timer);
    try { if (vr.rec && vr.rec.state !== 'inactive') vr.rec.stop(); } catch(_){}
    // onstop 里根据 sendIt 决定是否发送
    vr.sendIt = sendIt;
  }
  function startVoiceRecorder(){
    if (!S.sel) { setChatStatus('先选一个好友', true); return; }
    if (S.voiceRec) { stopVoiceRecorder(true); return; }
    if (!navigator.mediaDevices || !window.MediaRecorder) {
      setChatStatus('当前浏览器不支持录音（换 Chrome/Edge，且需要 HTTPS/localhost）', true);
      return;
    }
    navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation:true, noiseSuppression:true, autoGainControl:true },
      video: false
    }).then(function(stream){
      var types = ['audio/webm;codecs=opus', 'audio/webm', 'audio/mp4', 'audio/ogg;codecs=opus'];
      var mime = '';
      for (var i=0; i<types.length; i++) {
        try { if (MediaRecorder.isTypeSupported(types[i])) { mime = types[i]; break; } } catch(_){}
      }
      var rec;
      try { rec = new MediaRecorder(stream, mime ? { mimeType:mime, audioBitsPerSecond:32000 } : { audioBitsPerSecond:32000 }); }
      catch(_) { stream.getTracks().forEach(function(t){ t.stop(); }); setChatStatus('录音初始化失败', true); return; }
      var vr = { rec:rec, chunks:[], stream:stream, sendIt:true };
      S.voiceRec = vr;
      S.voiceStream = stream;
      rec.ondataavailable = function(ev){ if (ev.data && ev.data.size) vr.chunks.push(ev.data); };
      rec.onstop = function(){
        clearTimeout(vr.timer);
        try { stream.getTracks().forEach(function(t){ t.stop(); }); } catch(_){}
        if (S.voiceRec === vr) S.voiceRec = null;
        if (S.voiceStream === stream) S.voiceStream = null;
        setVoiceBtn(false);
        if (!vr.sendIt || !vr.chunks.length) { setChatStatus('已取消语音'); return; }
        var blob = new Blob(vr.chunks, { type: rec.mimeType || mime || 'audio/webm' });
        if (blob.size > 120000) { setChatStatus('语音太长（最多约 8 秒），已取消', true); return; }
        var fr = new FileReader();
        fr.onload = function(){
          var data = String(fr.result || '');
          if (!cleanAudio(data)) { setChatStatus('语音编码失败，已取消', true); return; }
          if (sendChat('', '', data)) setChatStatus('语音已发送');
        };
        fr.onerror = function(){ setChatStatus('读取录音失败', true); };
        fr.readAsDataURL(blob);
      };
      rec.start();
      setVoiceBtn(true);
      setChatStatus('🎤 录音中…再点一次结束并发送（最长约 8 秒）');
      vr.timer = setTimeout(function(){ stopVoiceRecorder(true); }, 8000);
    }).catch(function(e){
      setChatStatus('无法录音：' + ((e && e.message) || '麦克风被拒绝'), true);
    });
  }
  function toggleVoiceMessage(){
    if (S.voiceRec) stopVoiceRecorder(true);
    else startVoiceRecorder();
  }
  function sendChatTo(code, text, room, audio){
    code = friendFrom(code);
    if (!code || !findFriend(code)) return false;
    var prev = S.sel;
    S.sel = code;
    var ok = sendChat(text, room, audio);
    if (!ok && prev) {
      S.sel = prev;
      renderFriends(); renderChat();
    }
    return ok;
  }

  // ---------------- 联机邀请 ----------------
  function hostRoom(){
    var n = window.NET;
    return n && n.role === 'host' && n.code ? String(n.code).toUpperCase() : '';
  }
  function inviteFriend(code){
    code = friendFrom(code);
    if (!code) return;
    var room = hostRoom();
    if (!room) {
      setChatStatus('先创建房间，再回来点邀请', true);
      closeSocial();
      try { if (typeof window.openOnline === 'function') window.openOnline(); } catch(_){}
      return;
    }
    selectFriend(code);
    if (sendChat('来我房间一起踢：' + room, room)) {
      setChatStatus('邀请已发到聊天，对方点“加入房间”即可');
      toast('邀请已发送');
    }
  }
  function inviteSelected(){
    if (S.sel) inviteFriend(S.sel);
  }
  function joinRoom(code){
    code = String(code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 4);
    if (code.length !== 4) { toast('房间号不对'); return; }
    closeSocial();
    try { if (typeof window.openOnline === 'function') window.openOnline(); } catch(_){}
    setTimeout(function(){
      var inp = el('join-code');
      if (inp) inp.value = code;
      try { if (typeof window.netJoinRoom === 'function') window.netJoinRoom(); } catch(_){}
    }, 420);
  }

  // ---------------- 渲染 ----------------
  function renderAccount(){
    var f = el('acct-friend-code'), d = el('acct-device-code'), st = el('acct-stats');
    if (f) f.textContent = S.fc || '—';
    if (d) {
      if (d.dataset.shown === '1') d.textContent = S.acct || '—';
      else d.textContent = S.acct ? '••••-••••-••••' : '—';
    }
    if (st) {
      var p = localProfile(), t = stats(p);
      st.textContent = '本机：🪙 ' + t.coins + ' · 加点 ' + t.upg + ' 级 · 关卡 ' + t.levels + ' · 阵型 ' + t.forms + '/3';
    }
    renderAccountStats();
  }
  function renderAccountStats(){
    var st = el('acct-stats');
    if (!st) return;
    var p = localProfile(), t = stats(p);
    st.innerHTML = '🪙 ' + t.coins + ' · 加点 ' + t.upg + ' 级 · 关卡 ' + t.levels + ' · 阵型 ' + t.forms + '/3';
  }
  function renderFriends(){
    var box = el('friend-list');
    if (!box) return;
    if (!S.friends.length) {
      box.innerHTML = '<div class="social-empty">还没有好友。输入对方的好友码添加；对方先发消息也会出现在这里。</div>';
      return;
    }
    var html = '';
    for (var i = 0; i < S.friends.length; i++) {
      var f = S.friends[i];
      var on = online(f);
      var unread = int((S.chats[friendKey(f.code)] || {}).unread, 0, 999, 0);
      html += '<div class="friend-row' + (friendKey(S.sel) === friendKey(f.code) ? ' sel' : '') + '" data-code="' + esc(f.code) + '">' +
        '<span class="friend-dot' + (on ? ' on' : '') + '"></span>' +
        '<span class="friend-meta"><b>' + esc(f.name) + '</b><small>' + esc(f.code) + (f.stranger ? ' · 陌生人' : '') + '</small></span>' +
        (unread ? '<span class="friend-unread">' + unread + '</span>' : '') +
        '<span class="friend-acts">' +
          '<button class="mini-btn" data-act="chat" data-code="' + esc(f.code) + '">聊天</button>' +
          (hostRoom() ? '<button class="mini-btn gold" data-act="invite" data-code="' + esc(f.code) + '">邀请</button>' : '') +
          '<button class="mini-btn danger" data-act="del" data-code="' + esc(f.code) + '">×</button>' +
        '</span></div>';
    }
    box.innerHTML = html;
    updateBadge();
  }
  function renderChat(){
    var title = el('chat-title'), sub = el('chat-sub'), list = el('chat-list'),
        empty = el('chat-empty'), input = el('chat-input'), send = el('chat-send'),
        inv = el('chat-invite'), add = el('chat-add-stranger'), voice = el('chat-voice');
    var f = S.sel ? findFriend(S.sel) : null;
    if (title) title.textContent = f ? f.name : '选一个好友';
    if (sub) sub.textContent = f ? (f.code + ' · ' + (online(f) ? '在线' : '离线')) : '添加好友后就能聊天';
    if (inv) inv.classList.toggle('hidden', !(f && hostRoom()));
    if (add) add.classList.toggle('hidden', !(f && f.stranger));
    if (input) input.disabled = !f;
    if (send) send.disabled = !f;
    if (voice) voice.disabled = !f;
    if (!f) {
      if (list) { list.innerHTML = ''; list.style.display = 'none'; }
      if (empty) empty.classList.remove('hidden');
      return;
    }
    var c = getChat(f.code);
    if (empty) empty.classList.add('hidden');
    if (list) {
      list.style.display = 'flex';
      var html = '';
      for (var i = 0; i < c.messages.length; i++) {
        var m = c.messages[i];
        var t = m.ts ? new Date(m.ts) : null;
        var hh = t ? ('0' + t.getHours()).slice(-2) + ':' + ('0' + t.getMinutes()).slice(-2) : '';
        var aud = cleanAudio(m.audio);
        var bubble = (m.text ? esc(m.text) : '') +
          (aud ? '<audio class="chat-audio" controls preload="none" src="' + esc(aud) + '"></audio>' : '');
        html += '<div class="chat-msg' + (m.mine ? ' mine' : '') + '">' +
          '<div class="bubble">' + (bubble || '🎤 语音消息') + '</div>' +
          (m.room ? '<button class="mini-btn gold join-room" data-room="' + esc(m.room) + '">加入房间 ' + esc(m.room) + '</button>' : '') +
          '<small>' + esc(hh) + '</small></div>';
      }
      list.innerHTML = html;
      if (!html) list.innerHTML = '<div class="chat-empty-inline">还没有聊天，发第一条消息吧。</div>';
      list.scrollTop = list.scrollHeight;
    }
  }
  function updateBadge(){
    var b = el('social-badge'), n = chatTotalUnread();
    if (b) {
      b.textContent = n > 99 ? '99+' : String(n);
      b.classList.toggle('hidden', !n);
    }
  }

  // ---------------- 面板 ----------------
  function openSocial(){
    var p = el('social-panel');
    if (!p) return;
    S.panelOpen = true;
    p.classList.remove('hidden', 'closing');
    renderAccount(); renderFriends();
    if (!S.sel && S.friends.length) {
      var pick = null;
      for (var i = 0; i < S.friends.length; i++) {
        if (int((S.chats[friendKey(S.friends[i].code)] || {}).unread, 0, 999, 0) > 0) { pick = S.friends[i]; break; }
      }
      if (!pick) pick = S.friends[0];
      if (pick) S.sel = pick.code;
    }
    if (S.sel) {
      var pickedChat = getChat(S.sel);
      if (pickedChat.unread) { pickedChat.unread = 0; saveChats(); updateBadge(); renderFriends(); }
    }
    renderChat();
    setChatStatus('聊天走公共服务器，不加密；不要发真实姓名、学校、住址或密码。');
    ensureConnected().then(function(){
      publishPresence(true);
      if (!S.lastSync) initialSync();
      renderAccountStats();
    }).catch(function(){});
  }
  function closeSocial(){
    var p = el('social-panel');
    if (!p) return;
    if (S.voiceRec) stopVoiceRecorder(false);
    S.panelOpen = false;
    p.classList.add('closing');
    setTimeout(function(){ p.classList.add('hidden'); p.classList.remove('closing'); }, 170);
  }
  function toggleBind(){
    var e = el('acct-bind');
    if (e) e.classList.toggle('hidden');
  }
  function toggleDeviceCode(){
    var d = el('acct-device-code');
    if (!d) return;
    d.dataset.shown = d.dataset.shown === '1' ? '0' : '1';
    renderAccount();
  }
  function copyText(txt){
    txt = String(txt || '');
    if (!txt) return;
    function fallback(){
      try {
        var ta = document.createElement('textarea');
        ta.value = txt; ta.style.position = 'fixed'; ta.style.opacity = '0';
        document.body.appendChild(ta); ta.select(); document.execCommand('copy');
        document.body.removeChild(ta);
        toast('已复制');
      } catch(_) { toast('复制失败，请长按选择'); }
    }
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(txt).then(function(){ toast('已复制'); }).catch(fallback);
    } else fallback();
  }
  function copyAccountCode(which){
    if (which === 'device') copyText(S.acct);
    else copyText(S.fc);
  }
  function bindDevice(){
    var inp = el('acct-bind-input');
    var code = accountFrom(inp ? inp.value : '');
    if (!code) { setNetStatus('设备码格式不对，应该是 FS-XXXX-XXXX-XXXX', true); return; }
    if (accountFrom(S.acct) === code) { setNetStatus('这就是本机设备码，不用绑定', true); return; }
    setNetStatus('正在查找另一台设备…');
    ensureConnected().then(function(){
      pullProfilesFor(code, 2800, function(list){
        if (!list.length) {
          setNetStatus('没找到这台设备的档案：确认设备码没输错，且那台设备至少打开过一次游戏', true);
          return;
        }
        var local = localProfile();
        var merged = mergeProfiles(list.concat([local]));
        // 绑定新账号时，排位身份优先保留本机已有 ID，避免把本机榜上记录换成另一台设备的 ID。
        if (local.rankId) merged.rankId = local.rankId;
        if (local.keeperRankId) merged.keeperRankId = local.keeperRankId;
        S.pendingBind = { code: code, merged: merged, count: list.length };
        showBindPreview(merged, list.length);
        setNetStatus('找到 ' + list.length + ' 台设备；确认后合并到本机');
      }, true);
    }).catch(function(){
      setNetStatus('同步服务连不上，稍后再试', true);
    });
  }
  function statLine(label, t){
    return '<div class="preview-line"><span>' + esc(label) + '</span><b>🪙 ' + t.coins + ' · 加点 ' + t.upg + ' 级 · 关卡 ' + t.levels + ' · 阵型 ' + t.forms + '/3</b></div>';
  }
  function showBindPreview(merged, count){
    var e = el('acct-preview'), body = el('acct-preview-body');
    if (!e || !body) return;
    var local = localProfile();
    body.innerHTML = '<div class="preview-title">合并预览 · 找到 ' + count + ' 台设备</div>' +
      statLine('本机', stats(local)) + statLine('合并后', stats(merged)) +
      '<div class="preview-note">鱼币/加点/关卡逐项取最高；阵型空槽从另一台补；设备设置（画质/键位）不同步。</div>';
    e.classList.remove('hidden');
  }
  function cancelBind(){
    S.pendingBind = null;
    var e = el('acct-preview'); if (e) e.classList.add('hidden');
    setNetStatus('已取消绑定');
  }
  function applyBind(){
    if (!S.pendingBind) return;
    var b = S.pendingBind;
    lsSet(K.acct, b.code);
    if (b.merged.fc) lsSet(K.friend, b.merged.fc);
    if (S.connected) publishPresence(false);
    S.acct = b.code;
    if (b.merged.fc) S.fc = b.merged.fc;
    applyProfile(b.merged);
    S.pendingBind = null;
    setNetStatus('已绑定，正在刷新…');
    setTimeout(function(){ location.reload(); }, 350);
  }
  function syncAccount(){
    if (!S.connected) {
      ensureConnected().then(function(){ syncAccount(); }).catch(function(){ setNetStatus('同步服务连不上', true); });
      return;
    }
    setNetStatus('正在同步…');
    pullProfilesFor(S.acct, 2400, function(list){
      var local = localProfile();
      if (!list.length) {
        pushProfile(true);
        setNetStatus(S.brokerKind === 'live' ? '另一台设备不在线；等它上线后再点立即同步' : '本机档案已上传（云端还没有其他设备）');
        renderAccountStats();
        return;
      }
      var merged = mergeProfiles([local].concat(list));
      if (better(merged, local)) applyAndReload(merged, '已合并云端更高进度…');
      else {
        pushProfile(true);
        setNetStatus('已同步；云端没有更高进度');
        renderAccountStats();
      }
    }, S.brokerKind === 'live');
  }

  // ---------------- 事件绑定 ----------------
  function bindEvents(){
    var friendList = el('friend-list');
    if (friendList) friendList.addEventListener('click', function(e){
      var btn = e.target && e.target.closest ? e.target.closest('[data-act]') : null;
      var row = e.target && e.target.closest ? e.target.closest('.friend-row') : null;
      var code = btn ? btn.getAttribute('data-code') : (row ? row.getAttribute('data-code') : '');
      if (!code) return;
      var act = btn ? btn.getAttribute('data-act') : 'chat';
      if (act === 'del') removeFriend(code);
      else if (act === 'invite') inviteFriend(code);
      else selectFriend(code);
    });
    var chatList = el('chat-list');
    if (chatList) chatList.addEventListener('click', function(e){
      var b = e.target && e.target.closest ? e.target.closest('.join-room') : null;
      if (b) joinRoom(b.getAttribute('data-room'));
    });
    var ci = el('chat-input');
    if (ci) ci.addEventListener('keydown', function(e){
      if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); sendChatFromInput(); }
    });
    var ai = el('friend-add-input');
    if (ai) ai.addEventListener('keydown', function(e){
      if (e.key === 'Enter') { e.preventDefault(); addFriendFromInput(); }
    });
    var bi = el('acct-bind-input');
    if (bi) bi.addEventListener('keydown', function(e){
      if (e.key === 'Enter') { e.preventDefault(); bindDevice(); }
    });
    document.addEventListener('visibilitychange', function(){
      if (document.hidden) {
        publishPresence(false);
        pushProfile(false);
      } else {
        publishPresence(true);
        if (!S.connected) connect().then(initialSync).catch(function(){});
      }
    });
    window.addEventListener('pagehide', function(){ publishPresence(false); pushProfile(false); });
    window.addEventListener('online', function(){ if (!S.connected) connect().then(initialSync).catch(function(){}); });
    window.addEventListener('offline', function(){ S.connected = false; setNetStatus('设备离线，游戏可继续；联网后自动同步', true); });
  }

  // ---------------- 启动 ----------------
  function boot(){
    if (S.booted) return;
    S.booted = true;
    ensureIdentity();
    loadFriends();
    loadChats();
    S.lastHash = profileHash(localProfile());
    bindEvents();
    renderAccount();
    updateBadge();
    setChatStatus('聊天走公共服务器，不加密；不要发真实姓名、学校、住址或密码。');
    S.lastSync = Number(lsGet(K.lastSync, 0)) || 0;
    if (!TEST) {
      setTimeout(function(){
        connect().then(function(){ initialSync(); }).catch(function(){});
      }, 700);
    } else {
      setNetStatus('测试模式：不连接公共服务器');
      renderAccountStats();
    }
    S.tickTimer = setInterval(watchLocal, 2500);
    S.presenceTimer = setInterval(function(){ publishPresence(true); }, 25000);
  }

  window.ACCOUNT = {
    open: openSocial,
    close: closeSocial,
    addFriend: addFriend,
    removeFriend: removeFriend,
    selectFriend: selectFriend,
    sendChat: sendChat,
    sendChatTo: sendChatTo,
    inviteFriend: inviteFriend,
    joinRoom: joinRoom,
    syncNow: syncAccount,
    bindDevice: bindDevice,
    applyBind: applyBind,
    cancelBind: cancelBind,
    copyCode: copyAccountCode,
    toggleDevice: toggleDeviceCode,
    toggleBind: toggleBind,
    addFriendFromInput: addFriendFromInput,
    addSelectedStranger: addSelectedStranger,
    sendChatFromInput: sendChatFromInput,
    toggleVoiceMessage: toggleVoiceMessage,
    inviteSelected: inviteSelected,
    getState: function(){ return S; },
    _test: {
      mergeProfiles: mergeProfiles,
      localProfile: localProfile,
      stats: stats,
      applyProfile: applyProfile,
      normalizeProfile: normalizeProfile,
      accountFrom: accountFrom,
      friendFrom: friendFrom,
      cleaner: { nick: cleanNick, chat: cleanChat },
      injectDm: handleDm,
      render: function(){ renderAccount(); renderFriends(); renderChat(); updateBadge(); },
      fakeOnline: function(){
        S.connected = true;
        S.mq = {
          publish: function(t, p){ S.outbox.push([t, String(p)]); },
          subscribe: function(){},
          close: function(){}
        };
        renderAccountStats();
      },
      fakeOffline: function(){ S.connected = false; S.mq = null; renderAccountStats(); },
      outbox: function(){ return S.outbox.slice(); },
      clearOutbox: function(){ S.outbox.length = 0; }
    }
  };
  window.openSocial = openSocial;
  window.closeSocial = closeSocial;
  window.addFriendFromInput = addFriendFromInput;
  window.addFriendCode = addFriend;
  window.removeFriend = removeFriend;
  window.inviteFriend = inviteFriend;
  window.inviteSelected = inviteSelected;
  window.joinRoom = joinRoom;
  window.openRoomJoin = joinRoom;
  window.copyAccountCode = copyAccountCode;
  window.toggleDeviceCode = toggleDeviceCode;
  window.toggleBind = toggleBind;
  window.bindDevice = bindDevice;
  window.applyBind = applyBind;
  window.cancelBind = cancelBind;
  window.syncAccount = syncAccount;
  window.sendChatFromInput = sendChatFromInput;
  window.toggleVoiceMessage = toggleVoiceMessage;
  window.addSelectedStranger = addSelectedStranger;

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot);
  else boot();
})();

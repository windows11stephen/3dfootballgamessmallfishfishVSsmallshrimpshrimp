/* 鱼虾足球游戏大战 · 排位赛反作弊核心（v2）
 *
 * 规则：
 *   1) 成绩必须带 HMAC-SHA256 签名；手改分数、改进球/失球、改昵称、改时间都会验签失败。
 *   2) 成绩必须来自不低于 MIN_BUILD 的客户端；旧版本没有签名，且提交到旧主题，一律拒收。
 *   3) 服务器只认「进球 × 100 + 净胜球 × 10」算出来的分，客户端上报的 p 直接作废。
 *   4) 旧榜（zhujcup2026/rank/）只接受 2026-11-29 00:00 之前的历史成绩；
 *      迁移时按 g/c 重算总分并重新签名，历史记录不删除。
 *   5) 主题最后一段必须等于玩家 ID，防止往别人的主题里塞假成绩。
 *
 * 说明：纯前端 + 公共 MQTT 没有服务器私钥，无法做到密码学意义上的绝对防伪造；
 * 旧版、改包、手改 localStorage、直接向中继 publish 假 JSON 这几类都会被丢弃。
 * 真正要挡住“改客户端后重新签名”，需要把 SERVER_URL 指向 server/ 里的
 * Cloudflare Worker；私钥只放服务端环境变量，客户端只留公钥验签。
 */
(function(){
  'use strict';

  var BUILD = 2026120301;
  var MIN_BUILD = 2026112901;
  var VER = 2;
  var NS = 'zhujcup2026/r2/';
  var LEGACY_NS = 'zhujcup2026/rank/';
  // 2026-11-29 00:00:00 +08:00
  var CUTOFF = 1795881600000;
  var MAX_PAYLOAD = 1200;
  // 可选的服务端签名。留空时退回本地 HMAC；填上 Cloudflare Worker 地址后，
  // 新成绩必须带服务端 ECDSA 签名，改客户端代码也伪造不了（私钥只在服务端）。
  var SERVER_URL = '';
  var SERVER_BUILD = 2026120301;
  var SERVER_PUBKEY = {
    kty: 'EC',
    crv: 'P-256',
    x: 'ez45AVFji7biczYZBG3Un5AU6Fohs2Wu0Txvg_KHx4A',
    y: 'nwZwdmQu026OD2topCxkPC6GeKo6949_BMDqvQEaKWc'
  };

  // 密钥分片（Base64），运行时拼接，避免整串明文出现在源码里
  var K1 = 'ZJOs3AaMhda3IisdBwXwK';
  var K2 = 'TeVjAZLKRs63qwi4aQYMY';
  var K3 = '7uEwiugaVMZx+uadlkXsc7';
  var KEYSTR = '';
  try { KEYSTR = atob(K1 + K2 + K3); } catch(_) { KEYSTR = K1 + K2 + K3; }

  var ENC = new TextEncoder();
  var keyPromise = null;

  function subtle(){
    try { return (typeof crypto !== 'undefined' && crypto.subtle) ? crypto.subtle : null; }
    catch(_) { return null; }
  }
  function hex(buf){
    var b = new Uint8Array(buf), s = '';
    for(var i=0;i<b.length;i++) s += (b[i]<16?'0':'') + b[i].toString(16);
    return s;
  }
  function getKey(){
    if(keyPromise) return keyPromise;
    var st = subtle();
    if(!st) return Promise.reject(new Error('no-webcrypto'));
    keyPromise = st.importKey('raw', ENC.encode(KEYSTR), {name:'HMAC', hash:'SHA-256'}, false, ['sign']);
    return keyPromise;
  }
  function hmac(msg){
    var st = subtle();
    if(!st) return Promise.reject(new Error('no-webcrypto'));
    return getKey().then(function(k){
      return st.sign('HMAC', k, ENC.encode(msg));
    }).then(hex);
  }
  function canon(e){
    return ['v'+VER, e.s, e.id, e.n, e.p, e.g, e.c, e.t, e.b, e.x, e.f].join('\u0001');
  }
  function b64buf(b64){
    var bin = atob(String(b64 || ''));
    var out = new Uint8Array(bin.length);
    for(var i=0;i<bin.length;i++) out[i] = bin.charCodeAt(i);
    return out.buffer;
  }
  function verifyServerSig(o, srv){
    var st = subtle();
    if(!st || !srv) return Promise.resolve(false);
    return st.importKey('jwk', SERVER_PUBKEY, {name:'ECDSA', namedCurve:'P-256'}, false, ['verify'])
      .then(function(k){
        return st.verify({name:'ECDSA', hash:'SHA-256'}, k, b64buf(srv), ENC.encode(canon(o)));
      }).catch(function(){ return false; });
  }
  function serverSign(o){
    if(!SERVER_URL) return Promise.resolve(o);
    var url = String(SERVER_URL).replace(/\/+$/, '') + '/sign';
    return fetch(url, {
      method: 'POST',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify({entry:o})
    }).then(function(r){
      if(!r.ok) throw new Error('server-sign-' + r.status);
      return r.json();
    }).then(function(j){
      if(!j || !j.srv) throw new Error('server-sign-empty');
      return verifyServerSig(o, j.srv).then(function(ok){
        if(!ok) throw new Error('server-sign-bad');
        o.srv = String(j.srv);
        return o;
      });
    });
  }
  // 分数只按公式算，不信任上报值。进球不设封顶（高分是合法打出来的），
  // 上限只受字段范围 0..99 约束；防外挂靠签名 + 时间戳 + 重算，不靠砍高分。
  function scoreOf(g, c){
    g = Math.max(0, Math.min(99, Math.round(+g || 0)));
    c = Math.max(0, Math.min(99, Math.round(+c || 0)));
    return g * 100 + Math.max(0, g - c) * 10;
  }
  function rint(v, lo, hi){
    v = +v;
    if(!isFinite(v)) return null;
    v = Math.round(v);
    return (v < lo || v > hi) ? null : v;
  }
  function cleanNick(n){
    var s = String(n == null ? '' : n).replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 10);
    return s || '匿名';
  }
  function normalize(e){
    if(!e || typeof e !== 'object') return null;
    var id = String(e.id || '');
    if(!/^[A-Za-z0-9_-]{4,24}$/.test(id)) return null;
    var g = rint(e.g, 0, 99), c = rint(e.c, 0, 99);
    if(g === null || c === null) return null;
    if(g + c > 150) return null;
    var s = String(e.s || '');
    if(!/^\d{4}$/.test(s)){
      // 旧版按周分赛季（2026-W47）或本机 local 标记：归并到对应年份，历史不丢
      var ym = /^(\d{4})/.exec(s);
      s = ym ? ym[1] : String(new Date().getFullYear());
    }
    // 进球数不设额外上限：高分也是正常成绩，防外挂交给签名/时间戳/重算。
    var o = {
      id: id,
      n: cleanNick(e.n),
      p: scoreOf(g, c),
      g: g,
      c: c,
      s: s,
      t: Math.max(0, Math.round(+e.t || 0)),
      v: Math.round(+e.v || 0),
      b: Math.round(+e.b || 0),
      x: String(e.x || ''),
      f: String(e.f || ''),
      srv: String(e.srv || ''),
      sig: String(e.sig || '')
    };
    if(o.v === VER){
      if(o.x.length < 8 || o.x.length > 40) return null;
      if(o.f.length < 4 || o.f.length > 80) return null;
    }
    return o;
  }
  function plausible(o){
    if(!o) return false;
    // 字段本身已经限制在 0..99；这里只挡不可能的场次（进球+失球超过 150）
    if(o.g + o.c > 150) return false;
    var now = Date.now();
    if(o.t > now + 5 * 60 * 1000) return false;
    if(o.v === VER && o.t <= 0) return false;
    if(o.t > 0 && o.t < CUTOFF - 3 * 365 * 24 * 3600 * 1000) return false;
    return true;
  }
  function nonce(){
    try {
      var a = new Uint8Array(8);
      crypto.getRandomValues(a);
      return hex(a.buffer);
    } catch(_) {
      return (Date.now().toString(16) + Math.random().toString(16).slice(2)).slice(0, 16);
    }
  }
  function fp(str){
    var h = 0x811c9dc5, s = String(str || '');
    for(var i=0;i<s.length;i++){
      h ^= s.charCodeAt(i);
      h = (h + ((h<<1)+(h<<4)+(h<<7)+(h<<8)+(h<<24))) >>> 0;
    }
    return ('00000000' + h.toString(16)).slice(-8);
  }
  function seal(entry){
    var o = normalize(entry);
    if(!o) return Promise.reject(new Error('bad-entry'));
    o.v = VER;
    o.b = BUILD;
    o.t = Math.max(1, Math.round(+entry.t || Date.now()));
    if(!o.x) o.x = nonce();
    if(!o.f) o.f = 'nofp';
    o.p = scoreOf(o.g, o.c);
    return hmac(canon(o)).then(function(sig){
      o.sig = sig;
      return serverSign(o);
    });
  }
  function verify(o){
    if(!o || o.v !== VER || o.b < MIN_BUILD) return Promise.resolve(false);
    if(!/^[0-9a-f]{64}$/.test(String(o.sig || ''))) return Promise.resolve(false);
    return hmac(canon(o)).then(function(sig){
      var a = String(sig), b = String(o.sig), diff = 0;
      if(a.length !== b.length) return false;
      for(var i=0;i<a.length;i++) diff |= (a.charCodeAt(i) ^ b.charCodeAt(i));
      if(diff !== 0) return false;
      if(o.srv) return verifyServerSig(o, o.srv);
      // 配了服务端后，新版本成绩必须带 srv；旧版本（b < SERVER_BUILD）仍按 HMAC 兼容。
      if(SERVER_URL && o.b >= SERVER_BUILD) return false;
      return true;
    }).catch(function(){ return false; });
  }
  function accept(raw){
    var o = normalize(raw);
    if(!o) return Promise.resolve(null);
    if(!plausible(o)) return Promise.resolve(null);
    if(o.v === VER){
      return verify(o).then(function(ok){ return ok ? {kind:'v2', e:o} : null; });
    }
    if(o.v) return Promise.resolve(null);            // 未知协议版本
    if(o.t && o.t > CUTOFF) return Promise.resolve(null); // 旧版在截止后提交的成绩一律拒收
    return Promise.resolve({kind:'legacy', e:o});    // 旧榜历史成绩：保留，p 已按公式重算
  }
  function acceptList(list){
    return Promise.all((list || []).map(accept)).then(function(rs){
      return rs.filter(function(x){ return !!x; });
    });
  }
  // ===== 守门排位签名（与球员排位分开的规范串，字段：赛季/难度/ID/昵称/成绩/时长/扑救/时间戳）=====
  var KVER = 1;
  function canonKeeper(e){
    return ['kv'+KVER, e.s, e.d, e.id, e.n, e.p, e.t, e.sv, e.ts, e.b].join('\u0001');
  }
  function sealKeeper(entry){
    if(!entry || typeof entry !== 'object') return Promise.reject(new Error('bad-entry'));
    var o = {
      id: String(entry.id || ''),
      n: cleanNick(entry.n),
      p: Math.max(0, Math.min(999999, Math.round(+entry.p || 0))),
      t: Math.max(0, Math.min(99999, Math.round(+entry.t || 0))),
      sv: Math.max(0, Math.min(9999, Math.round(+entry.sv || 0))),
      d: (entry.d === 'easy' || entry.d === 'nightmare') ? entry.d : 'hard',
      s: /^\d{4}$/.test(String(entry.s || '')) ? String(entry.s) : String(new Date().getFullYear()),
      ts: Math.max(1, Math.round(+entry.ts || Date.now())),
      b: BUILD,
      v: KVER
    };
    if(!/^[A-Za-z0-9_-]{4,24}$/.test(o.id)) return Promise.reject(new Error('bad-id'));
    return hmac(canonKeeper(o)).then(function(sig){ o.sig = sig; return o; });
  }
  function acceptKeeper(raw){
    if(!raw || raw.v !== KVER) return Promise.resolve(null);
    if(!/^[0-9a-f]{64}$/.test(String(raw.sig || ''))) return Promise.resolve(null);
    var o = {
      id: String(raw.id || ''),
      n: cleanNick(raw.n),
      p: Math.max(0, Math.min(999999, Math.round(+raw.p || 0))),
      t: Math.max(0, Math.min(99999, Math.round(+raw.t || 0))),
      sv: Math.max(0, Math.min(9999, Math.round(+raw.sv || 0))),
      d: (raw.d === 'easy' || raw.d === 'nightmare') ? raw.d : 'hard',
      s: String(raw.s || ''),
      ts: Math.max(0, Math.round(+raw.ts || 0)),
      b: Math.round(+raw.b || 0),
      v: KVER,
      sig: String(raw.sig || '')
    };
    if(!/^[A-Za-z0-9_-]{4,24}$/.test(o.id)) return Promise.resolve(null);
    if(!o.ts) return Promise.resolve(null);
    if(o.ts > Date.now() + 5 * 60 * 1000) return Promise.resolve(null);
    return hmac(canonKeeper(o)).then(function(sig){
      var a = String(sig), b = String(o.sig), diff = 0;
      if(a.length !== b.length) return null;
      for(var i=0;i<a.length;i++) diff |= (a.charCodeAt(i) ^ b.charCodeAt(i));
      return diff === 0 ? o : null;
    }).catch(function(){ return null; });
  }
  function topicFor(id, season){
    return NS + String(season || new Date().getFullYear()) + '/' + String(id);
  }
  function legacyTopicFor(id, season){
    return LEGACY_NS + String(season || new Date().getFullYear()) + '/' + String(id);
  }
  // 仅用于本地测试/部署切换：设置签名服务地址和公钥。
  function setServerConfig(cfg){
    cfg = cfg || {};
    if(typeof cfg.url === 'string') SERVER_URL = cfg.url;
    if(cfg.pubkey && typeof cfg.pubkey === 'object') SERVER_PUBKEY = cfg.pubkey;
    if(cfg.build) SERVER_BUILD = Math.round(+cfg.build) || SERVER_BUILD;
  }

  window.RANKGUARD = {
    BUILD: BUILD,
    MIN_BUILD: MIN_BUILD,
    VER: VER,
    SERVER_URL: SERVER_URL,
    SERVER_BUILD: SERVER_BUILD,
    NS: NS,
    LEGACY_NS: LEGACY_NS,
    CUTOFF: CUTOFF,
    MAX_PAYLOAD: MAX_PAYLOAD,
    scoreOf: scoreOf,
    seal: seal,
    verify: verify,
    serverSign: serverSign,
    verifyServerSig: verifyServerSig,
    setServerConfig: setServerConfig,
    accept: accept,
    acceptList: acceptList,
    sealKeeper: sealKeeper,
    acceptKeeper: acceptKeeper,
    canonKeeper: canonKeeper,
    normalize: normalize,
    canon: canon,
    cleanNick: cleanNick,
    nonce: nonce,
    fp: fp,
    topicFor: topicFor,
    legacyTopicFor: legacyTopicFor
  };
})();

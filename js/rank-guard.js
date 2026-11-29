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
 * 但旧版、改包、手改 localStorage、直接向中继 publish 假 JSON 这几类都会被丢弃。
 */
(function(){
  'use strict';

  var BUILD = 2026112901;
  var MIN_BUILD = 2026112901;
  var VER = 2;
  var NS = 'zhujcup2026/r2/';
  var LEGACY_NS = 'zhujcup2026/rank/';
  // 2026-11-29 00:00:00 +08:00
  var CUTOFF = 1795881600000;
  var MAX_PAYLOAD = 1200;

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
  function scoreOf(g, c){
    g = Math.max(0, Math.min(99, Math.round(+g || 0)));
    c = Math.max(0, Math.min(99, Math.round(+c || 0)));
    return Math.min(30, g) * 100 + Math.max(0, g - c) * 10;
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
    if(g + c > 120) return null;
    var s = String(e.s || '');
    if(!/^\d{4}$/.test(s)){
      // 旧版按周分赛季（2026-W47）或本机 local 标记：归并到对应年份，历史不丢
      var ym = /^(\d{4})/.exec(s);
      s = ym ? ym[1] : String(new Date().getFullYear());
    }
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
    if(o.g > 60 || o.c > 60) return false;
    if(o.g + o.c > 120) return false;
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
      return o;
    });
  }
  function verify(o){
    if(!o || o.v !== VER || o.b < MIN_BUILD) return Promise.resolve(false);
    if(!/^[0-9a-f]{64}$/.test(String(o.sig || ''))) return Promise.resolve(false);
    return hmac(canon(o)).then(function(sig){
      var a = String(sig), b = String(o.sig), diff = 0;
      if(a.length !== b.length) return false;
      for(var i=0;i<a.length;i++) diff |= (a.charCodeAt(i) ^ b.charCodeAt(i));
      return diff === 0;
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
  function topicFor(id, season){
    return NS + String(season || new Date().getFullYear()) + '/' + String(id);
  }
  function legacyTopicFor(id, season){
    return LEGACY_NS + String(season || new Date().getFullYear()) + '/' + String(id);
  }

  window.RANKGUARD = {
    BUILD: BUILD,
    MIN_BUILD: MIN_BUILD,
    VER: VER,
    NS: NS,
    LEGACY_NS: LEGACY_NS,
    CUTOFF: CUTOFF,
    MAX_PAYLOAD: MAX_PAYLOAD,
    scoreOf: scoreOf,
    seal: seal,
    verify: verify,
    accept: accept,
    acceptList: acceptList,
    normalize: normalize,
    canon: canon,
    cleanNick: cleanNick,
    nonce: nonce,
    fp: fp,
    topicFor: topicFor,
    legacyTopicFor: legacyTopicFor
  };
})();

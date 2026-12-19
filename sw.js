const CACHE_NAME="zhuj-cup-2026-runtime-v2";function pageKey(u){let p=u.pathname;if(p.endsWith("/"))p+="index.html";return u.origin+p}
function assetKey(u){return u.origin+u.pathname+u.search}
async function put(c,k,r){if(r&&r.ok){try{await c.put(k,r.clone())}catch(e){}}}
self.addEventListener("install",e=>{e.waitUntil(self.skipWaiting())});
self.addEventListener("activate",e=>{e.waitUntil((async()=>{const ks=await caches.keys();await Promise.all(ks.filter(k=>k!==CACHE_NAME&&k.indexOf("zhuj-cup")===0).map(k=>caches.delete(k)));await self.clients.claim()})())});
self.addEventListener("message",e=>{const d=e.data||{};if(!d||d.type!=="warm"||!Array.isArray(d.urls))return;e.waitUntil((async()=>{const c=await caches.open(CACHE_NAME);for(const u of d.urls.slice(0,48)){try{const url=new URL(u,self.location.origin);if(url.origin!==self.location.origin||/\/sw\.js$/i.test(url.pathname))continue;const k=url.pathname.endsWith("/")||url.pathname.endsWith(".html")?pageKey(url):assetKey(url);if(await c.match(k))continue;await put(c,k,await fetch(u))}catch(err){}}})())});
self.addEventListener("fetch",e=>{
 const req=e.request;if(req.method!=="GET")return;let u;try{u=new URL(req.url)}catch(err){return}if(u.origin!==self.location.origin||/\/sw\.js$/i.test(u.pathname))return;
 if(req.mode==="navigate"){
  e.respondWith((async()=>{
   const c=await caches.open(CACHE_NAME),k=pageKey(u),hit=await c.match(k);
   const net=fetch(req,{cache:"no-store"}).then(async r=>{if(!r||!r.ok)throw new Error("bad");await put(c,k,r);return r});
   if(!hit){try{return await net}catch(err){return new Response("鱼虾足球游戏大战 当前离线，请联网后重试。",{status:503,headers:{"Content-Type":"text/plain; charset=utf-8"}})}}
   e.waitUntil(net.catch(()=>{}));return hit;
  })());return;
 }
 e.respondWith((async()=>{
  const c=await caches.open(CACHE_NAME),k=assetKey(u),hit=await c.match(k);if(hit)return hit;
  try{const r=await fetch(req);await put(c,k,r);return r}catch(err){return new Response("",{status:504,statusText:"Offline"})}
 })());
});

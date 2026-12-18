/* 鱼虾足球：页面导航与脚本走网络优先（换域名/CDN 后不会卡在旧版），图片图标走缓存优先；发版改 CACHE_NAME。 */
const CACHE_NAME="zhuj-cup-2026-v1.1.0";
const PRECACHE=["./","./index.html","./experiment.html","./ranking.html","./keeper.html","./privacy.html","./terms.html","./code-of-conduct.html","./report.html","./support.html","./legal.css","./manifest.webmanifest","./favicon.ico","./js/three.min.js","./js/online.js","./js/account.js","./js/rank-guard.js","./js/pwa.js","./fb/20_hd.jpg","./fb/21.jpg","./fb/24.jpg","./fb/32.jpg","./icons/icon-72-noface.png","./icons/icon-96-noface.png","./icons/icon-144-noface.png","./icons/icon-192-noface.png","./icons/icon-384-noface.png","./icons/icon-512-noface.png","./icons/icon-512-maskable-noface.png","./icons/apple-touch-icon-noface.png"];
const CACHE_FIRST=/\.(png|jpe?g|webp|gif|svg|ico|woff2?|ttf|mp3|wav|ogg)$/i;

self.addEventListener("install",function(event){
  event.waitUntil((async function(){
    const cache=await caches.open(CACHE_NAME);
    await Promise.all(PRECACHE.map(function(p){return cache.add(p).catch(function(){})}));
    await self.skipWaiting();
  })());
});

self.addEventListener("activate",function(event){
  event.waitUntil((async function(){
    const keys=await caches.keys();
    await Promise.all(keys.filter(function(k){return k!==CACHE_NAME}).map(function(k){return caches.delete(k)}));
    await self.clients.claim();
  })());
});

self.addEventListener("fetch",function(event){
  const req=event.request;
  if(req.method!=="GET")return;
  let url;
  try{url=new URL(req.url)}catch(e){return}
  if(url.origin!==self.location.origin)return;
  const key=url.origin+url.pathname;

  if(req.mode==="navigate"){
    event.respondWith((async function(){
      const cache=await caches.open(CACHE_NAME);
      try{
        const fresh=await fetch(req,{cache:"no-store"});
        if(fresh&&fresh.ok)cache.put(key,fresh.clone());
        return fresh;
      }catch(e){
        const hit=(await cache.match(key))||(await cache.match(url.origin+url.pathname.replace(/[^/]*$/,"index.html")));
        return hit||new Response("鱼虾足球游戏大战 当前离线，请联网后重试。",{status:503,headers:{"Content-Type":"text/plain; charset=utf-8"}});
      }
    })());
    return;
  }

  event.respondWith((async function(){
    const cache=await caches.open(CACHE_NAME);
    const isMedia=CACHE_FIRST.test(url.pathname);
    if(isMedia){
      const hit=await cache.match(key);
      if(hit)return hit;
    }
    try{
      const fresh=await fetch(req,{cache:"no-store"});
      if(fresh&&fresh.ok)cache.put(key,fresh.clone());
      return fresh;
    }catch(e){
      const hit=await cache.match(key);
      return hit||new Response("",{status:504,statusText:"Offline"});
    }
  })());
});

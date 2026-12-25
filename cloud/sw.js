// Keep cloud data out of the service worker and its caches.
self.addEventListener('fetch',event=>{
 if(event.request.mode==='navigate' && new URL(event.request.url).origin===self.location.origin)event.respondWith(fetch(event.request))
})

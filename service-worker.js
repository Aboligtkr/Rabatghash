/* Rabatghash Kingdom Web Push service worker */
// فعّل النسخة الجديدة مباشرة بدل انتظار إغلاق كل الصفحات
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', event => event.waitUntil(self.clients.claim()));

self.addEventListener('push', event => {
  let payload = {};
  try { payload = event.data ? event.data.json() : {}; }
  catch (_) { payload = { body: event.data ? event.data.text() : '' }; }

  const title = payload.title || 'المملكة الربطخشاوية';
  const options = {
    body: payload.body || 'لديك رسالة جديدة',
    icon: '/assets/logo/logo.png',
    badge: '/assets/logo/logo.png',
    tag: `rabatghash-${payload.chatType || 'chat'}`,
    renotify: true,
    data: { url: payload.url || '/', chatType: payload.chatType || 'public' }
  };
  event.waitUntil(self.registration.showNotification(title, options));
});

self.addEventListener('notificationclick', event => {
  event.notification.close();
  const target = new URL(event.notification.data?.url || '/', self.location.origin).href;
  event.waitUntil((async () => {
    const windows = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    // نافذة على نفس العنوان المطلوب: يكفي التركيز عليها بدون إعادة تحميل
    const same = windows.find(client => client.url === target);
    if (same) return same.focus();
    const client = windows[0];
    if (client) {
      try {
        await client.focus();
        if (await client.navigate(target)) return;
      } catch (_) { /* تعذر التنقل، نفتح نافذة جديدة */ }
    }
    if (self.clients.openWindow) await self.clients.openWindow(target);
  })());
});

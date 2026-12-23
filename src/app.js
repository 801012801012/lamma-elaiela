/* لمة العيلة — app (part 1: core, realtime, chat) */
(function () {
  'use strict';

  var KV = 'https://kvdb.io/__BUCKET__';
  var MQ_TOPIC = 'lamma/__TOPIC__';
  var MQ_BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  var K = {
    cfg: 'fam-cfg', chat: 'fam-chat', photos: 'fam-photos', occ: 'fam-occ', mem: 'fam-mem',
    members: 'fam-members', stickers: 'fam-stickers', surprises: 'fam-surprises', media: 'fam-m-'
  };

  var $ = function (s, r) { return (r || document).querySelector(s); };
  var $$ = function (s, r) { return Array.prototype.slice.call((r || document).querySelectorAll(s)); };

  var store = {
    get: function (k, d) { try { var v = localStorage.getItem('lamma.' + k); return v ? JSON.parse(v) : d; } catch (e) { return d; } },
    set: function (k, v) { try { localStorage.setItem('lamma.' + k, JSON.stringify(v)); } catch (e) {} },
    del: function (k) { try { localStorage.removeItem('lamma.' + k); } catch (e) {} }
  };

  var L = {};
  var S = {
    me: null, cfg: null,
    chat: [], photos: [], occ: [], mem: [], members: [], stickers: [], surprises: [], groups: [],
    curGroup: 'all', isAdmin: false, status: [],
    media: new Map(), online: new Map(),
    view: 'home', ws: null, connected: false, retry: 0,
    replyTo: null, albumId: null, playing: null, fileMode: 'chat', pendingMemId: null,
    typing: {}, search: ''
  };

  function chatKeyOf(m) {
    if (m && m.dm && m.dm.length === 2) {
      var other = m.dm[0] === S.me.id ? m.dm[1] : m.dm[0];
      return 'dm:' + other;
    }
    return (m && m.g) || 'all';
  }
  function visibleToMe(m) {
    if (!m) return false;
    if (m.dm && m.dm.length === 2) return m.dm.indexOf(S.me.id) >= 0;
    return true;
  }
  function hiddenForMe(m) { return !!(m && m.hiddenFor && m.hiddenFor.indexOf(S.me.id) >= 0); }

  function seenByOthers(m) {
    if (!m || m.by !== S.me.id) return false;
    var g = m.g || 'all';
    for (var i = 0; i < S.members.length; i++) {
      var mm = S.members[i];
      if (!mm || mm.id === S.me.id || !mm.reads) continue;
      if ((mm.reads[g] || 0) >= m.ts) return true;
    }
    return false;
  }

  /* ---------- helpers ---------- */
  function uid() { return Date.now().toString(36) + Math.random().toString(36).slice(2, 8); }
  function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
    });
  }
  var nf = new Intl.NumberFormat('ar-EG');
  function arNum(n) { return nf.format(n); }
  var AV = ['#0E6B5A', '#B4682A', '#6A5ACD', '#B03A5B', '#2C7DA0', '#7A5C2E', '#8A4F7D', '#3F7D20', '#C0392B'];
  function colorFor(name) {
    var h = 0, s = String(name || '?');
    for (var i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) >>> 0;
    return AV[h % AV.length];
  }
  var timeFmt = new Intl.DateTimeFormat('ar-EG', { hour: 'numeric', minute: '2-digit' });
  var monthFmt = new Intl.DateTimeFormat('ar-EG', { month: 'short' });
  var fullFmt = new Intl.DateTimeFormat('ar-EG', { day: 'numeric', month: 'long', year: 'numeric' });
  var wdFmt = new Intl.DateTimeFormat('ar-EG', { weekday: 'long' });
  function fmtTime(ts) { return timeFmt.format(new Date(ts)); }
  function fmtClock(sec) { var m = Math.floor(sec / 60), s = Math.floor(sec % 60); return m + ':' + String(s).padStart(2, '0'); }
  function dayKey(ts) { var d = new Date(ts); return d.getFullYear() + '-' + d.getMonth() + '-' + d.getDate(); }
  function fmtDay(ts) {
    var d = new Date(ts), now = new Date();
    var a = new Date(now.getFullYear(), now.getMonth(), now.getDate());
    var b = new Date(d.getFullYear(), d.getMonth(), d.getDate());
    var diff = Math.round((a - b) / 86400000);
    if (diff === 0) return 'النهاردة';
    if (diff === 1) return 'امبارح';
    if (diff > 1 && diff < 7) return wdFmt.format(d);
    return fullFmt.format(d);
  }
  function flash(what) {
    if (document.hidden) return;
    var t = $('#toast');
    if (!t) return;
    t.textContent = 'تحديث مباشر: ' + what;
    t.hidden = false;
    clearTimeout(flash._t);
    flash._t = setTimeout(function () { t.hidden = true; }, 1600);
  }
  var toastTimer;
  function toast(msg) {
    var t = $('#toast'); if (!t) return;
    t.textContent = msg; t.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(function () { t.hidden = true; }, 3400);
  }

  /* ---------- storage ---------- */
  async function kvGet(key, dflt) {
    try {
      var r = await fetch(KV + '/' + key, { cache: 'no-store' });
      if (!r.ok) return dflt;
      var t = await r.text();
      if (!t) return dflt;
      return JSON.parse(t);
    } catch (e) { return dflt; }
  }
  async function kvGetStrict(key) {
    try {
      var r = await fetch(KV + '/' + key, { cache: 'no-store' });
      if (r.status === 404) return { ok: true, value: null };
      if (!r.ok) return { ok: false, value: null };
      var t = await r.text();
      if (!t) return { ok: true, value: null };
      return { ok: true, value: JSON.parse(t) };
    } catch (e) { return { ok: false, value: null }; }
  }
  async function kvPut(key, val) {
    var r = await fetch(KV + '/' + key, {
      method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(val)
    });
    if (!r.ok) throw new Error('kv ' + r.status);
    return true;
  }

  /* ---------- realtime ---------- */
  var connTimer = null;
  function setConn(ok) {
    S.connected = ok;
    var dot = document.getElementById('connDot');
    if (!dot) {
      dot = document.createElement('span');
      dot.id = 'connDot'; dot.className = 'conn-dot'; dot.title = 'حالة الاتصال';
      var actions = document.querySelector('.top-actions');
      if (actions) actions.appendChild(dot); else return;
    }
    if (ok) {
      clearTimeout(connTimer);
      dot.classList.remove('off'); dot.classList.add('on');
    } else {
      clearTimeout(connTimer);
      connTimer = setTimeout(function () { dot.classList.add('off'); dot.classList.remove('on'); }, 6000);
    }
  }
  var mq = null, brokerIdx = 0;
  function connect() {
    if (typeof mqtt === 'undefined') { setTimeout(connect, 2500); return; }
    try { if (mq) { mq.removeAllListeners(); mq.end(true); } } catch (e) {}
    var url = MQ_BROKERS[brokerIdx % MQ_BROKERS.length];
    var c;
    try {
      c = mqtt.connect(url, {
        clientId: 'lam_' + Math.random().toString(16).slice(2, 10),
        clean: true, reconnectPeriod: 2500, connectTimeout: 8000, keepalive: 30, protocolVersion: 4
      });
    } catch (e) { setConn(false); return; }
    mq = c;
    c.on('connect', function () {
      S.retry = 0; setConn(true);
      c.subscribe(MQ_TOPIC, { qos: 0 });
      announce(); syncChat();
    });
    c.on('message', function (t, payload) {
      var p; try { p = JSON.parse(payload.toString()); } catch (e) { return; }
      onEvent(p);
    });
    c.on('close', function () { setConn(false); });
    c.on('offline', function () { setConn(false); });
    c.on('error', function () { brokerIdx++; setConn(false); });
  }
  async function publish(obj) {
    try {
      if (!mq || !mq.connected) return false;
      mq.publish(MQ_TOPIC, JSON.stringify(obj), { qos: 0 });
      return true;
    } catch (e) { return false; }
  }
  function onEvent(p) {
    if (!p || !p.t) return;
    if (p.t === 'msg' && p.m) {
      if (p.m.by === S.me.id) return;
      if (mergeMsg(p.m)) {
        renderChat();
        if (L.onIncoming) L.onIncoming(p.m); else notifyNew(p.m);
        if (S.view !== 'chat' && L.markTab) L.markTab('chat');
      }
    } else if (p.t === 'del') {
      S.chat = S.chat.filter(function (m) { return m.id !== p.id; });
      renderChat();
    } else if (p.t === 'mem' && Array.isArray(p.list)) {
      S.mem = p.list; if (L.renderMem) L.renderMem(); if (L.renderHome) L.renderHome(); flash('الذاكرة');
      if (S.view !== 'memory' && L.markTab) L.markTab('memory');
    } else if (p.t === 'occ' && Array.isArray(p.list)) {
      S.occ = p.list; if (L.renderOcc) L.renderOcc(); if (L.renderHome) L.renderHome(); if (L.renderAlbum && S.albumId) L.renderAlbum(); flash('المناسبات');
      if (S.view !== 'occ' && L.markTab) L.markTab('occ');
    } else if (p.t === 'surprise' && Array.isArray(p.list)) {
      S.surprises = p.list; if (L.renderSurprises) L.renderSurprises(); if (L.renderHome) L.renderHome(); flash('المفاجآت');
      if (S.view !== 'surprise' && L.markTab) L.markTab('surprise');
    } else if (p.t === 'members' && Array.isArray(p.list)) {
      S.members = p.list; if (L.refreshAdmin) L.refreshAdmin(); if (L.renderHome) L.renderHome(); renderChat();
    } else if (p.t === 'stickers' && Array.isArray(p.list)) {
      S.stickers = p.list;
    } else if (p.t === 'removed' && p.id) {
      if (S.me && p.id === S.me.id) {
        store.del('session'); store.del('me');
        try { alert('تم إخراجك من لمة العيلة بواسطة المشرف.'); } catch (e) {}
        location.reload();
      } else {
        S.members = S.members.filter(function (m) { return m.id !== p.id; });
        if (L.renderHome) L.renderHome();
        renderChat();
      }
    } else if (p.t === 'groups' && Array.isArray(p.list)) {
      S.groups = p.list; if (L.renderGroups) L.renderGroups(); renderChat(); flash('المجموعات');
    } else if (p.t === 'theme' && p.theme) {
      S.cfg = S.cfg || {}; S.cfg.theme = p.theme;
      if (L.refreshTheme) L.refreshTheme();
      flash('ثيم العيلة');
    } else if (p.t === 'seen' && Array.isArray(p.ids) && p.by) {
      var changed = false;
      for (var si = 0; si < S.chat.length; si++) {
        var sm = S.chat[si];
        if (p.ids.indexOf(sm.id) < 0) continue;
        sm.views = sm.views || [];
        if (sm.views.indexOf(p.by) < 0) { sm.views.push(p.by); changed = true; }
      }
      if (changed) renderChat();
    } else if (p.t === 'typing' && p.by && p.by !== S.me.id) {
      S.typing[p.by] = { name: p.name || 'حد', g: p.g || 'all', ts: Date.now() };
      if (L.renderTyping) L.renderTyping();
    } else if (p.t === 'read' && p.by && p.by !== S.me.id) {
      for (var mi = 0; mi < S.members.length; mi++) {
        if (S.members[mi].id === p.by) { S.members[mi].reads = S.members[mi].reads || {}; S.members[mi].reads[p.g || 'all'] = p.ts || Date.now(); }
      }
      renderChat();
    } else if (p.t === 'hi' && p.id) {
      S.online.set(p.id, { name: p.name, ts: Date.now() });
      if (L.renderPresence) L.renderPresence(); if (L.renderHome) L.renderHome();
    } else if (p.t === 'status' && Array.isArray(p.list)) {
      var beforeIds = (S.status || []).map(function (s) { return s.id; });
      S.status = p.list;
      if (L.renderStatus) L.renderStatus();
      if (L.noteNewStatus) p.list.forEach(function (s) { if (beforeIds.indexOf(s.id) < 0) L.noteNewStatus(s); });
    } else if (p.t === 'photo' && p.list) {
      S.photos = p.list; renderHome();
    }
  }

  var announced = 0;
  function announce() {
    if (!S.me) return;
    if (Date.now() - announced < 90000) return;
    announced = Date.now();
    publish({ t: 'hi', id: S.me.id, name: S.me.name });
  }
  function onlineNames() {
    var now = Date.now(), names = [];
    S.online.forEach(function (v, k) { if (k !== S.me.id && now - v.ts < 180000) names.push(v.name); });
    return names;
  }
  function renderPresence() {
    var names = onlineNames(), line = $('#presenceLine');
    if (!line) return;
    if (!names.length) line.textContent = 'بيتنا الرقمي';
    else if (names.length === 1) line.textContent = names[0] + ' معاك دلوقتي';
    else line.textContent = names.slice(0, 2).join(' و ') + ' و' + arNum(names.length - 2) + ' كمان';
  }

  /* ---------- messages ---------- */
  function mergeMsg(m) {
    if (!m || !m.id) return false;
    for (var i = 0; i < S.chat.length; i++) {
      if (S.chat[i].id === m.id) {
        S.chat[i] = Object.assign({}, S.chat[i], m);
        return 'updated';
      }
    }
    S.chat.push(m);
    S.chat.sort(function (a, b) { return a.ts - b.ts; });
    return true;
  }
  var saveTimer;
  function saveChat() {
    clearTimeout(saveTimer);
    saveTimer = setTimeout(function () {
      kvPut(K.chat, { messages: S.chat.slice(-300), updatedAt: Date.now() }).catch(function () {});
    }, 700);
  }
  async function syncChat() {
    var d = await kvGet(K.chat, null);
    if (!d || !Array.isArray(d.messages)) return;
    var changed = false;
    d.messages.forEach(function (m) { if (mergeMsg(m)) changed = true; });
    if (changed) renderChat();
  }
  async function sendMsg(m) {
    mergeMsg(m); renderChat(true); saveChat();
    await publish({ t: 'msg', m: m });
    askNotify();
  }
  function notifyNew(m) {
    if (!document.hidden || !('Notification' in window) || Notification.permission !== 'granted') return;
    var body = m.sticker ? 'ستيكر' : (m.text ? m.text.slice(0, 120) : (m.media && m.media.kind === 'voice' ? 'فويس' : 'صورة'));
    try { new Notification(m.name || 'لمة العيلة', { body: body, icon: 'icon.svg', tag: 'lamma' }); } catch (e) {}
  }
  var askedNotify = false;
  function askNotify() {
    if (askedNotify) return;
    askedNotify = true;
    if ('Notification' in window && Notification.permission === 'default') {
      try { Notification.requestPermission(); } catch (e) {}
    }
  }

  setInterval(function () { if (!S.connected && S.me) syncChat(); }, 12000);

  /* ---------- media ---------- */
  function blobToB64(blob) {
    return new Promise(function (res, rej) {
      var fr = new FileReader();
      fr.onload = function () { res(String(fr.result).split(',')[1] || ''); };
      fr.onerror = rej;
      fr.readAsDataURL(blob);
    });
  }
  var MEDIA_LIMIT = 620 * 1024; // base64 chars we allow per stored file

  async function shrinkTo(blob, maxChars) {
    var src;
    try { src = await decodeImage(blob); } catch (e) { return null; }
    var w0 = src.width || src.naturalWidth || 0, h0 = src.height || src.naturalHeight || 0;
    if (!w0 || !h0) return null;
    var dims = [1600, 1280, 1000, 800, 600, 420];
    var quals = [0.8, 0.7, 0.6, 0.5];
    for (var i = 0; i < dims.length; i++) {
      for (var j = 0; j < quals.length; j++) {
        var sc = Math.min(1, dims[i] / Math.max(w0, h0));
        var c = document.createElement('canvas');
        c.width = Math.max(1, Math.round(w0 * sc)); c.height = Math.max(1, Math.round(h0 * sc));
        var ctx = c.getContext('2d');
        ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, c.width, c.height);
        ctx.drawImage(src, 0, 0, c.width, c.height);
        var out = await new Promise(function (res) { c.toBlob(res, 'image/jpeg', quals[j]); });
        if (!out) continue;
        var d = await blobToB64(out);
        if (d.length <= maxChars) return { blob: out, data: d, w: c.width, h: c.height, mime: 'image/jpeg' };
      }
    }
    return null;
  }

  async function putMedia(blob, meta) {
    var data = await blobToB64(blob);
    var m = meta || {};
    if (data.length > MEDIA_LIMIT) {
      var small = await shrinkTo(blob, MEDIA_LIMIT);
      if (!small) throw new Error('too-big');
      data = small.data; m = Object.assign({}, m, { w: small.w, h: small.h, mime: small.mime });
      blob = small.blob;
    }
    var id = uid();
    await kvPut(K.media + id, Object.assign({ mime: (m.mime || blob.type || ''), data: data, ts: Date.now() }, m));
    return id;
  }
  async function getMedia(id) {
    if (!id) return null;
    if (S.media.has(id)) return S.media.get(id);
    var d = await kvGet(K.media + id, null);
    if (!d || !d.data) return null;
    var bin = atob(d.data), arr = new Uint8Array(bin.length);
    for (var i = 0; i < bin.length; i++) arr[i] = bin.charCodeAt(i);
    var url = URL.createObjectURL(new Blob([arr], { type: d.mime || 'application/octet-stream' }));
    S.media.set(id, url);
    return url;
  }
  function decodeImage(file) {
    return new Promise(async function (res, rej) {
      if (window.createImageBitmap) {
        try { return res(await createImageBitmap(file, { imageOrientation: 'from-image' })); } catch (e) {}
        try { return res(await createImageBitmap(file)); } catch (e) {}
      }
      var url = URL.createObjectURL(file);
      var img = new Image();
      img.onload = function () { URL.revokeObjectURL(url); res(img); };
      img.onerror = function () { URL.revokeObjectURL(url); rej(new Error('decode')); };
      img.src = url;
    });
  }

  function loadHeic() {
    if (window.heic2any) return Promise.resolve(window.heic2any);
    return new Promise(function (res, rej) {
      var s = document.createElement('script');
      s.src = 'https://cdn.jsdelivr.net/npm/heic2any@0.0.4/dist/heic2any.min.js';
      s.onload = function () { res(window.heic2any); };
      s.onerror = rej;
      document.head.appendChild(s);
    });
  }

  async function prepareImage(file, max) {
    max = max || 1600;
    var name = file.name || '';
    var isGif = /^image\/gif$/i.test(file.type) || /\.gif$/i.test(name);
    if (isGif && file.size <= 3 * 1024 * 1024) {
      return { blob: file, w: 0, h: 0, mime: 'image/gif' };
    }
    var src;
    try {
      src = await decodeImage(file);
    } catch (e) {
      var heic = /heic|heif/i.test(file.type) || /\.(heic|heif)$/i.test(name);
      if (heic) {
        try {
          var h2a = await loadHeic();
          var out = await h2a({ blob: file, toType: 'image/jpeg', quality: 0.9 });
          var conv = Array.isArray(out) ? out[0] : out;
          src = await decodeImage(conv);
        } catch (e2) { src = null; }
      }
      if (!src) {
        // last resort: keep the original bytes, never refuse a file the browser picked as an image
        var looksImage = /^image\//i.test(file.type || '') || /\.(jpe?g|png|webp|gif|bmp|heic|heif|avif)$/i.test(name);
        if (!looksImage) throw new Error('not-image');
        return { blob: file, w: 0, h: 0, mime: file.type || 'image/jpeg', original: true };
      }
    }
    var w = src.width || src.naturalWidth || 0;
    var h = src.height || src.naturalHeight || 0;
    if (!w || !h) throw new Error('not-image');
    var sc = Math.min(1, max / Math.max(w, h));
    var tw = Math.max(1, Math.round(w * sc));
    var th = Math.max(1, Math.round(h * sc));
    var c = document.createElement('canvas');
    c.width = tw; c.height = th;
    var ctx = c.getContext('2d');
    ctx.fillStyle = '#ffffff';
    ctx.fillRect(0, 0, tw, th);
    ctx.imageSmoothingEnabled = true;
    ctx.imageSmoothingQuality = 'high';
    ctx.drawImage(src, 0, 0, tw, th);
    if (src.close) { try { src.close(); } catch (e) {} }
    var blob = await new Promise(function (res) { c.toBlob(res, 'image/jpeg', 0.8); });
    if (!blob) throw new Error('encode');
    return { blob: blob, w: tw, h: th, mime: 'image/jpeg' };
  }

  /* ---------- chat render ---------- */
  function nearBottom() {
    var v = $('.view[data-view="chat"]');
    return v.scrollHeight - v.scrollTop - v.clientHeight < 140;
  }
  function scrollBottom() {
    var v = $('.view[data-view="chat"]');
    v.scrollTop = v.scrollHeight;
  }
  function voiceHTML(md) {
    var bars = '', seed = String(md.id || 'x');
    for (var i = 0; i < 24; i++) {
      var h = 6 + ((seed.charCodeAt(i % seed.length) * (i + 5)) % 16);
      bars += '<i style="--h:' + h + 'px"></i>';
    }
    return '<div class="voice" data-voice="' + esc(md.id) + '" data-dur="' + (md.dur || 0) + '">' +
      '<button class="vplay" type="button" aria-label="تشغيل"><svg class="ic"><use href="#i-play"/></svg></button>' +
      '<div class="vwave">' + bars + '</div><span class="vtime">' + fmtClock(md.dur || 0) + '</span>' +
      '<audio preload="none"></audio></div>';
  }
  function quoteHTML(q) {
    if (!q) return '';
    var label = q.kind === 'sticker' ? 'ستيكر' : (q.kind === 'image' ? 'صورة' : (q.kind === 'voice' ? 'فويس' : q.text));
    return '<span class="quote"><b>' + esc(q.name) + '</b><span>' + esc(label || '') + '</span></span>';
  }
  function avInner(id, name) {
    var mm = null;
    for (var i = 0; i < S.members.length; i++) if (S.members[i].id === id) mm = S.members[i];
    if (mm && mm.avatar) return '<img data-media="' + esc(mm.avatar) + '" alt="">';
    return esc(String(name || '?').trim().charAt(0));
  }
  function bubbleHTML(m) {
    var mine = m.by === S.me.id;
    if (m.del) {
      var avd = mine ? '' : '<div class="avatar" style="background:' + colorFor(m.name) + '">' + avInner(m.by, m.name) + '</div>';
      return '<div class="msg' + (mine ? ' mine' : '') + '" data-mid="' + esc(m.id) + '">' + avd +
        '<div class="bubble del-bubble"><span class="who">' + (mine ? '' : esc(m.name)) + '</span><div class="txt del">🚫 الرسالة دي اتحذفت</div><div class="meta">' + fmtTime(m.ts) + '</div></div></div>';
    }
    var inner = quoteHTML(m.replyTo);
    if (m.sticker) {
      inner += m.sticker.mediaId
        ? '<img class="stk" data-media="' + esc(m.sticker.mediaId) + '" alt="ستيكر">'
        : '<span class="emoji-stk">' + esc(m.sticker.emoji || '🤍') + '</span>';
    }
    if (m.media) {
      if (m.media.kind === 'image') inner += '<img class="ph" data-media="' + esc(m.media.id) + '" alt="صورة">';
      else inner += voiceHTML(m.media);
    }
    if (m.text) inner += '<div class="txt">' + esc(m.text) + '</div>';
    var av = mine ? '' : '<div class="avatar" style="background:' + colorFor(m.name) + '">' + avInner(m.by, m.name) + '</div>';
    var who = mine ? '' : '<span class="who">' + esc(m.name) + '</span>';
    var starred = m.stars && m.stars.length ? '<span class="star-on">★</span>' : '';
    var tick = mine ? '<span class="tick">' + (seenByOthers(m) ? '✓✓' : '✓') + '</span>' : '';
    return '<div class="msg' + (mine ? ' mine' : '') + '" data-mid="' + esc(m.id) + '">' + av +
      '<div class="bubble">' + who + inner + '<div class="meta">' + fmtTime(m.ts) + starred + tick + '</div></div></div>';
  }
  function renderChat(forceBottom) {
    var list = $('#chatList');
    if (!list) return;
    var stick = forceBottom || nearBottom();
    var html = '', lastDay = null;
    for (var i = 0; i < S.chat.length; i++) {
      var m = S.chat[i];
      if (!visibleToMe(m) || hiddenForMe(m)) continue;
      if (chatKeyOf(m) !== (S.curGroup || 'all')) continue;
      if (S.search && (m.by === 'sys' || String(m.text || '').toLowerCase().indexOf(S.search.toLowerCase()) < 0)) continue;
      var k = dayKey(m.ts);
      if (k !== lastDay) { html += '<div class="day-sep">' + esc(fmtDay(m.ts)) + '</div>'; lastDay = k; }
      if (m.by === 'sys') { html += '<div class="sysmsg">' + esc(m.text) + '</div>'; continue; }
      html += bubbleHTML(m);
    }
    if (!S.chat.length) html = '<div class="empty">لسه مفيش كلام…<br>ابعت أول رسالة للعيلة 🤍</div>';
    list.innerHTML = html;
    hydrate(list);
    if (stick) scrollBottom();
    markVisibleSeen();
  }
  var seenSent = {};
  function markVisibleSeen() {
    if (!S.me) return;
    var ids = [];
    for (var i = 0; i < S.chat.length; i++) {
      var m = S.chat[i];
      if (!visibleToMe(m) || hiddenForMe(m) || m.by === S.me.id || m.by === 'sys') continue;
      if (chatKeyOf(m) !== (S.curGroup || 'all')) continue;
      if (m.views && m.views.indexOf(S.me.id) >= 0) continue;
      if (seenSent[m.id]) continue;
      seenSent[m.id] = 1; ids.push(m.id);
    }
    if (!ids.length) return;
    if (publish) publish({ t: 'seen', ids: ids, by: S.me.id });
  }

  async function hydrate(root) {
    var imgs = $$('img[data-media]', root);
    await Promise.all(imgs.map(async function (el) {
      var url = await getMedia(el.dataset.media);
      if (url) el.src = url;
    }));
  }

  /* ---------- voice playback ---------- */
  function stopPlaying() {
    if (!S.playing) return;
    try { S.playing.audio.pause(); } catch (e) {}
    clearInterval(S.playing.timer);
    S.playing.el.classList.remove('playing');
    var ic = S.playing.el.querySelector('.vplay use');
    if (ic) ic.setAttribute('href', '#i-play');
    S.playing = null;
  }
  async function toggleVoice(el) {
    var audio = el.querySelector('audio');
    if (S.playing && S.playing.el === el) { stopPlaying(); return; }
    stopPlaying();
    if (!audio.src) {
      var url = await getMedia(el.dataset.voice);
      if (!url) { toast('الفويس مش متاح'); return; }
      audio.src = url;
    }
    el.classList.add('playing');
    el.querySelector('.vplay use').setAttribute('href', '#i-pause');
    var bars = $$('.vwave i', el);
    var dur = Number(el.dataset.dur) || audio.duration || 1;
    var state = { el: el, audio: audio, timer: null };
    S.playing = state;
    state.timer = setInterval(function () {
      var p = audio.currentTime / (audio.duration || dur || 1);
      var n = Math.round(p * bars.length);
      bars.forEach(function (b, i) { b.classList.toggle('on', i < n); });
      el.querySelector('.vtime').textContent = fmtClock(audio.currentTime || 0);
    }, 120);
    audio.onended = function () {
      bars.forEach(function (b) { b.classList.remove('on'); });
      el.querySelector('.vtime').textContent = fmtClock(dur);
      stopPlaying();
    };
    try { await audio.play(); } catch (e) { stopPlaying(); }
  }

  /* ---------- recording ---------- */
  var rec = null;
  async function startRec() {
    if (!navigator.mediaDevices || !window.MediaRecorder) { toast('المتصفح ده مش بيسجل صوت'); return; }
    try {
      var stream = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true } });
      var types = ['audio/webm;codecs=opus', 'audio/webm', 'audio/mp4', 'audio/ogg;codecs=opus'];
      var mime = '';
      for (var i = 0; i < types.length; i++) {
        if (MediaRecorder.isTypeSupported && MediaRecorder.isTypeSupported(types[i])) { mime = types[i]; break; }
      }
      var opts = { audioBitsPerSecond: 24000 };
      if (mime) opts.mimeType = mime;
      var mr = new MediaRecorder(stream, opts);
      var chunks = [];
      mr.ondataavailable = function (e) { if (e.data && e.data.size) chunks.push(e.data); };
      rec = { mr: mr, chunks: chunks, stream: stream, t0: Date.now(), timer: null };
      mr.start(250);
      $('#recBar').hidden = false; $('#composer').style.display = 'none';
      $('#recTime').textContent = '0:00';
      rec.timer = setInterval(function () { $('#recTime').textContent = fmtClock((Date.now() - rec.t0) / 1000); }, 250);
    } catch (e) { toast('محتاج إذن الميكروفون'); }
  }
  function stopRec(send) {
    if (!rec) return;
    var r = rec; rec = null;
    clearInterval(r.timer);
    $('#recBar').hidden = true; $('#composer').style.display = '';
    var dur = Math.max(1, Math.round((Date.now() - r.t0) / 1000));
    r.mr.onstop = async function () {
      r.stream.getTracks().forEach(function (t) { t.stop(); });
      if (!send) return;
      var blob = new Blob(r.chunks, { type: r.mr.mimeType || 'audio/webm' });
      if (blob.size < 900) { toast('التسجيل قصير جدًا'); return; }
      toast('بنرفع الفويس…');
      var id = await putMedia(blob, { dur: dur });
      await sendMsg(makeMsg({ media: { id: id, kind: 'voice', dur: dur } }));
    };
    r.mr.stop();
  }

  /* ---------- message factory ---------- */
  function makeMsg(extra) {
    var m = { id: uid(), ts: Date.now(), by: S.me.id, name: S.me.name, text: '', g: S.curGroup || 'all' };
    if (String(S.curGroup || '').indexOf('dm:') === 0) {
      var other = String(S.curGroup).slice(3);
      m.dm = [S.me.id, other].sort();
      delete m.g;
    }
    if (S.replyTo) {
      m.replyTo = { id: S.replyTo.id, name: S.replyTo.name, text: (S.replyTo.text || '').slice(0, 120), kind: S.replyTo.kind || 'text' };
      if (L.clearReply) L.clearReply();
    }
    return Object.assign(m, extra || {});
  }

  window.__lamma = L;
  Object.assign(L, { S: S, $: $, $$: $$, esc: esc, uid: uid, toast: toast, kvGet: kvGet, kvPut: kvPut, publish: publish,
    getMedia: getMedia, putMedia: putMedia, chatKeyOf: chatKeyOf, visibleToMe: visibleToMe, hiddenForMe: hiddenForMe, prepareImage: prepareImage, sendMsg: sendMsg, makeMsg: makeMsg, fmtTime: fmtTime,
    renderChat: renderChat, hydrate: hydrate, arNum: arNum, fmtClock: fmtClock, colorFor: colorFor, store: store, avInner: avInner, flash: flash, KV: KV, kvGetStrict: kvGetStrict,
    fullFmt: fullFmt, monthFmt: monthFmt, toggleVoice: toggleVoice, setConn: setConn, connect: connect, syncChat: syncChat, announce: announce, renderPresence: renderPresence, startRec: startRec, stopRec: stopRec });
})();

/* لمة العيلة — app (part 1: core, realtime, chat) */
(function () {
  'use strict';

  var KV = 'https://kvdb.io/9t5TUX6JHnZd34Cfiyyu2U';
  var MQ_TOPIC = 'lamma/lamma-soswkv4q8gmw5yx1g5';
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
/* لمة العيلة — app (part 2: home, memory, occasions, albums, surprises, stickers, wiring) */
(function () {
  'use strict';
  var L = window.__lamma;
  var S = L.S, $ = L.$, $$ = L.$$, esc = L.esc, uid = L.uid, toast = L.toast;
  var kvGet = L.kvGet, kvPut = L.kvPut, publish = L.publish, getMedia = L.getMedia, putMedia = L.putMedia;
  var sendMsg = L.sendMsg, makeMsg = L.makeMsg, hydrate = L.hydrate, arNum = L.arNum, colorFor = L.colorFor, prepareImage = L.prepareImage, fmtTime = L.fmtTime, chatKeyOf = L.chatKeyOf;
  var store = L.store, fullFmt = L.fullFmt, monthFmt = L.monthFmt;
  var K = {
    chat: 'fam-chat', occ: 'fam-occ', mem: 'fam-mem', members: 'fam-members', groups: 'fam-groups',
    stickers: 'fam-stickers', surprises: 'fam-surprises', photos: 'fam-photos', media: 'fam-m-', cfg: 'fam-cfg', status: 'fam-status'
  };

  /* ---------- reply ---------- */
  L.clearReply = function () {
    S.replyTo = null;
    var bar = $('#replyBar'); if (bar) bar.hidden = true;
  };
  function setReply(m) {
    S.replyTo = m;
    $('#replyWho').textContent = m.name;
    var t = m.text || (m.sticker ? 'ستيكر' : (m.media ? (m.media.kind === 'voice' ? 'فويس' : 'صورة') : ''));
    $('#replyText').textContent = t;
    $('#replyBar').hidden = false;
    var inp = $('#msgInput'); if (inp) inp.focus();
  }

  /* ---------- views ---------- */
  function setView(name) {
    S.view = name;
    $$('.view').forEach(function (v) { v.classList.toggle('is-active', v.dataset.view === name); });
    $$('.tab').forEach(function (t) {
      t.classList.toggle('is-active', t.dataset.goto === name);
      if (t.dataset.goto === name) t.classList.remove('has-new');
    });
    var cw = $('#composerWrap');
    if (cw) cw.style.display = name === 'chat' ? '' : 'none';
    if (name === 'chat') {
      setTimeout(function () { var v = $('.view[data-view="chat"]'); if (v) v.scrollTop = v.scrollHeight; }, 30);
      if (typeof refreshFamily === 'function') refreshFamily();
      if (typeof markRead === 'function') setTimeout(function () { markRead(S.curGroup || 'all'); }, 900);
    }
    if (name === 'home') renderHome();
    if (name === 'memory') renderMem();
    if (name === 'occ') renderOcc();
    if (name === 'surprise') renderSurprises();
  }
  function markTab(name) {
    var t = $('.tab[data-goto="' + name + '"]');
    if (t) t.classList.add('has-new');
  }

  /* ---------- sheets ---------- */
  function openSheet(html) { $('#sheetBody').innerHTML = html; $('#sheetOverlay').hidden = false; }
  function closeSheet() { $('#sheetOverlay').hidden = true; $('#sheetBody').innerHTML = ''; }

  /* ---------- members ---------- */
  function saveMembers() {
    try { store.set('membersCache', S.members); } catch (e) {}
    kvPut(K.members, S.members).catch(function () {});
    publish({ t: 'members', list: S.members });
  }
  function upsertMe(status) {
    if (!S.me) return;
    var found = null;
    for (var i = 0; i < S.members.length; i++) if (S.members[i].id === S.me.id) found = S.members[i];
    if (!found) {
      // ربط عضو قديم بنفس الاسم — بس لو العضو ده مش مربوط بحساب تاني
      var same = null;
      var accounts = S.accounts || [];
      for (var j = 0; j < S.members.length; j++) {
        var cand = S.members[j];
        if (String(cand.name || '').trim() !== String(S.me.name).trim()) continue;
        var takenByOther = accounts.some(function (a) { return a.id === cand.id && String(a.phone) !== String(S.me.phone || ''); });
        if (takenByOther) continue;
        same = cand;
      }
      if (same) { S.me.id = same.id; store.set('me', S.me); found = same; }
    }
    if (!found) {
      found = { id: S.me.id, name: S.me.name, status: status || 'موجود', color: colorFor(S.me.name), ts: Date.now() };
      S.members.push(found);
    } else {
      found.name = S.me.name;
      if (status != null) found.status = status;
      found.ts = Date.now();
    }
    saveMembers();
  }

  /* ---------- home ---------- */
  function renderHome() {
    if (!S.me) return;
    $('#myName').textContent = S.me.name;
    var memCount = S.mem.length, photoCount = 0;
    S.mem.forEach(function (m) { photoCount += (m.mediaIds ? m.mediaIds.length : 0); });
    S.occ.forEach(function (o) { photoCount += (o.album ? o.album.length : 0); });
    var names = L.S.online ? onlineCount() : 0;
    $('#heroSub').textContent = (S.cfg && S.cfg.name ? S.cfg.name : 'لمة العيلة') + ' — بيتنا الرقمي';
    $('#heroStats').innerHTML =
      '<span class="hero-stat"><b>' + arNum(Math.max(S.members.length, 1)) + '</b> فرد</span>' +
      '<span class="hero-stat"><b>' + arNum(memCount) + '</b> لحظة</span>' +
      '<span class="hero-stat"><b>' + arNum(photoCount) + '</b> صورة</span>' +
      (names ? '<span class="hero-stat"><b>' + arNum(names) + '</b> معاك دلوقتي</span>' : '');

    var list = S.members.slice().sort(function (a, b) {
      if (a.id === S.me.id) return -1;
      if (b.id === S.me.id) return 1;
      return (b.ts || 0) - (a.ts || 0);
    });
    if (!list.length) list = [{ id: S.me.id, name: S.me.name, status: 'موجود' }];
    $('#membersList').innerHTML = list.slice(0, 20).map(function (m) {
      var on = S.online.has(m.id) && (Date.now() - S.online.get(m.id).ts < 180000);
      var mine = m.id === S.me.id;
      return '<button class="member' + (mine ? ' me' : '') + '" type="button" data-member="' + esc(m.id) + '">' +
        '<div class="av" style="background:' + colorFor(m.name) + '">' + L.avInner(m.id, m.name) +
        (on && !mine ? '<span class="on"></span>' : '') + '</div>' +
        '<span class="nm">' + esc(m.name) + '</span>' +
        '<span class="st">' + esc(m.status || (mine ? 'غيّر حالتك' : 'في البيت')) + '</span></button>';
    }).join('');
    hydrate($('#membersList'));

    var cards = '';
    var lastMem = S.mem.slice().sort(function (a, b) { return (b.ts || 0) - (a.ts || 0); })[0];
    cards += cardHTML('time', '', 'آخر لحظة',
      lastMem ? lastMem.title : 'لسه مفيش لحظات محفوظة',
      lastMem ? (lastMem.text || fullFmt.format(new Date(lastMem.date || lastMem.ts))) : 'ابدأ أول لحظة',
      'memory');
    var nextO = nextOccasion();
    cards += cardHTML('cal', '', nextO ? nextO.label : 'المناسبات',
      nextO ? nextO.o.title : 'ضيف أول مناسبة',
      nextO ? nextO.when : 'عيد ميلاد أو ذكرى', 'occ');
    var locked = S.surprises.filter(function (s) { return s.unlockAt > Date.now(); }).length;
    cards += cardHTML('gift', 'gold', 'صندوق المفاجآت',
      locked ? arNum(locked) + ' رسالة مقفولة' : 'مفيش مفاجآت مقفولة',
      'رسالة تفتح في يومها', 'surprise');
    $('#homeCards').innerHTML = cards;
  }
  function onlineCount() {
    var n = 0, now = Date.now();
    S.online.forEach(function (v, k) { if (k !== S.me.id && now - v.ts < 180000) n++; });
    return n;
  }
  function cardHTML(icon, cls, title, sub, hint, go) {
    return '<button class="card" type="button" data-goto="' + go + '">' +
      '<div class="card-ic ' + cls + '"><svg class="ic"><use href="#i-' + icon + '"/></svg></div>' +
      '<div class="card-body"><h4>' + esc(title) + '</h4><p>' + esc(sub) + '</p></div>' +
      '<div class="card-go"><svg class="ic"><use href="#i-back"/></svg></div></button>';
  }

  /* ---------- occasions ---------- */
  function nextOcc(o) {
    var p = String(o.date || '').split('-').map(Number);
    var y = p[0], m = p[1], d = p[2];
    if (!m || !d) return null;
    var today = new Date(); today.setHours(0, 0, 0, 0);
    var t = new Date(today.getFullYear(), m - 1, d);
    if (o.yearly !== false) { if (t < today) t = new Date(today.getFullYear() + 1, m - 1, d); }
    else if (y) t = new Date(y, m - 1, d);
    return { date: t, days: Math.round((t - today) / 86400000) };
  }
  function nextOccasion() {
    var best = null;
    S.occ.forEach(function (o) {
      var n = nextOcc(o); if (!n) return;
      if (!best || n.date < best.n.date) best = { o: o, n: n };
    });
    if (!best) return null;
    var when = best.n.days === 0 ? 'النهاردة 🎉' : (best.n.days === 1 ? 'بكرة' : 'باقي ' + arNum(best.n.days) + ' يوم');
    return { o: best.o, n: best.n, when: when, label: 'أقرب مناسبة' };
  }
  function renderOcc() {
    var box = $('#occList');
    if (!S.occ.length) {
      box.innerHTML = '<div class="empty">مفيش مناسبات لسه.<br>ضيف عيد ميلاد أو ذكرى عشان منساهاش 🤍</div>';
      return;
    }
    var rows = S.occ.map(function (o) { return { o: o, n: nextOcc(o) }; }).filter(function (r) { return r.n; })
      .sort(function (a, b) { return a.n.date - b.n.date; });
    box.innerHTML = rows.map(function (r) {
      var o = r.o, n = r.n, cls = 'chip', label;
      if (n.days === 0) { cls += ' today'; label = 'النهاردة 🎉'; }
      else if (n.days === 1) { cls += ' soon'; label = 'بكرة'; }
      else if (n.days <= 10) { cls += ' soon'; label = 'باقي ' + arNum(n.days) + ' يوم'; }
      else label = fullFmt.format(n.date);
      var alb = (o.album || []).length;
      return '<button class="occ-card" type="button" data-album="' + esc(o.id) + '">' +
        '<div class="occ-date"><b>' + arNum(n.date.getDate()) + '</b><span>' + monthFmt.format(n.date) + '</span></div>' +
        '<div class="occ-main"><h3>' + esc(o.title) + '</h3><p>' +
        esc(o.who || (o.yearly !== false ? 'كل سنة' : '')) +
        (alb ? ' · <span class="occ-album-badge">' + arNum(alb) + ' في الألبوم</span>' : '') +
        '</p></div><span class="' + cls + '">' + label + '</span></button>';
    }).join('');
  }
  function occasionSheet() {
    openSheet('<h2>مناسبة جديدة</h2><p class="sub">عيد ميلاد، ذكرى جواز، أو أي يوم مهم.</p>' +
      '<label class="field"><span>اسم المناسبة</span><input id="occTitle" placeholder="عيد ميلاد ماما" maxlength="60"></label>' +
      '<label class="field"><span>لمين؟ (اختياري)</span><input id="occWho" placeholder="ماما" maxlength="30"></label>' +
      '<label class="field"><span>التاريخ</span><input id="occDate" type="date"></label>' +
      '<label class="checkline"><input id="occYearly" type="checkbox" checked> تتكرر كل سنة</label>' +
      '<button class="primary-btn" id="occSave" type="button">حفظ المناسبة</button>');
    $('#occDate').value = new Date().toISOString().slice(0, 10);
    $('#occSave').onclick = async function () {
      var title = $('#occTitle').value.trim(), date = $('#occDate').value;
      if (!title || !date) { toast('اكتب الاسم والتاريخ'); return; }
      var o = { id: uid(), title: title, who: $('#occWho').value.trim(), date: date, yearly: $('#occYearly').checked, album: [], by: S.me.id, ts: Date.now() };
      S.occ.push(o); renderOcc(); renderHome(); closeSheet();
      try { await kvPut(K.occ, S.occ); } catch (e) { toast('مش عارف أحفظ، جرّب تاني'); }
      publish({ t: 'occ', list: S.occ });
      setView('occ'); toast('اتحفظت 🤍');
    };
  }

  /* ---------- album ---------- */
  function openAlbum(occId) {
    S.albumId = occId;
    var o = S.occ.filter(function (x) { return x.id === occId; })[0];
    if (!o) return;
    $('#albumTitle').textContent = o.title;
    var n = nextOcc(o);
    $('#albumSub').textContent = (o.who ? o.who + ' · ' : '') + (n ? fullFmt.format(n.date) : '') + ' · ' + arNum((o.album || []).length) + ' صورة';
    renderAlbum();
    setView('album');
  }
  function renderAlbum() {
    var o = S.occ.filter(function (x) { return x.id === S.albumId; })[0];
    if (!o) return;
    var items = o.album || [];
    var grid = $('#albumGrid');
    if (!items.length) { grid.innerHTML = '<div class="empty">الألبوم فاضي.<br>ضيف أول صورة من المناسبة دي 🤍</div>'; return; }
    grid.innerHTML = items.slice().reverse().map(function (p) {
      return '<button class="tile" type="button" data-pic="' + esc(p.mediaId) + '" data-cap="' + esc(p.caption || '') + '">' +
        '<img data-media="' + esc(p.mediaId) + '" alt="' + esc(p.caption || '') + '">' +
        (p.caption ? '<span class="cap">' + esc(p.caption) + '</span>' : '') + '</button>';
    }).join('');
    hydrate(grid);
  }
  function albumAddSheet(mediaId) {
    openSheet('<h2>صورة في الألبوم</h2><p class="sub">اكتب تعليق صغير لو حابب.</p>' +
      '<label class="field"><span>التعليق</span><input id="capInput" placeholder="كان يوم جميل 🤍" maxlength="60"></label>' +
      '<button class="primary-btn" id="capSave" type="button">ارفعها</button>');
    $('#capSave').onclick = async function () {
      var o = S.occ.filter(function (x) { return x.id === S.albumId; })[0];
      if (!o) { closeSheet(); return; }
      o.album = o.album || [];
      o.album.push({ mediaId: mediaId, caption: $('#capInput').value.trim(), by: S.me.id, name: S.me.name, ts: Date.now() });
      renderAlbum(); renderOcc(); renderHome(); closeSheet();
      try { await kvPut(K.occ, S.occ); } catch (e) { toast('مش عارف أحفظ'); }
      publish({ t: 'occ', list: S.occ });
      toast('الصورة في الألبوم 🤍');
    };
  }

  /* ---------- memories ---------- */
  function renderMem() {
    var box = $('#memList');
    if (!S.mem.length) {
      box.innerHTML = '<div class="empty">أول لحظة بتتكتب هنا.<br>يوم جمعة، رحلة، أو موقف ضحكنا فيه 🤍</div>';
      return;
    }
    var rows = S.mem.slice().sort(function (a, b) { return String(b.date || '').localeCompare(String(a.date || '')); });
    box.innerHTML = rows.map(function (m) {
      var y = (m.date || '').slice(0, 4);
      var imgs = (m.mediaIds || []).map(function (id) {
        return '<img data-media="' + esc(id) + '" alt="' + esc(m.title) + '">';
      }).join('');
      return '<div class="mem"><div class="mem-year">' + esc(y ? arNum(Number(y)) : '') + '</div>' +
        '<h3>' + esc(m.title) + '</h3>' + (m.text ? '<p>' + esc(m.text) + '</p>' : '') +
        (imgs ? '<div class="mem-photos">' + imgs + '</div>' : '') +
        (m.occTitle ? '<span class="mem-tag">' + esc(m.occTitle) + '</span>' : '') + '</div>';
    }).join('');
    hydrate(box);
  }
  function memorySheet() {
    var occOpts = '<option value="">بدون مناسبة</option>' + S.occ.map(function (o) {
      return '<option value="' + esc(o.id) + '">' + esc(o.title) + '</option>';
    }).join('');
    openSheet('<h2>لحظة جديدة</h2><p class="sub">اكتب اليوم اللي مش عايزين ننساه.</p>' +
      '<label class="field"><span>العنوان</span><input id="memTitle" placeholder="يوم ما اتجمعنا كلنا" maxlength="70"></label>' +
      '<label class="field"><span>التاريخ</span><input id="memDate" type="date"></label>' +
      '<label class="field"><span>الحكاية</span><textarea id="memText" placeholder="احكي اللي حصل…" maxlength="900"></textarea></label>' +
      '<label class="field"><span>تابعة لمناسبة؟</span><select id="memOcc">' + occOpts + '</select></label>' +
      '<label class="checkline"><input id="memPhotoChk" type="checkbox" checked> معاها صور</label>' +
      '<button class="primary-btn" id="memSave" type="button">حفظ اللحظة</button>');
    $('#memDate').value = new Date().toISOString().slice(0, 10);
    $('#memSave').onclick = async function () {
      var title = $('#memTitle').value.trim();
      if (!title) { toast('اكتب عنوان للحظة'); return; }
      var occId = $('#memOcc').value;
      var occTitle = '';
      if (occId) { var o = S.occ.filter(function (x) { return x.id === occId; })[0]; occTitle = o ? o.title : ''; }
      var mem = { id: uid(), title: title, date: $('#memDate').value, text: $('#memText').value.trim(), mediaIds: [], occId: occId || null, occTitle: occTitle, by: S.me.id, ts: Date.now() };
      var wantPhoto = $('#memPhotoChk').checked;
      closeSheet();
      S.mem.push(mem); renderMem(); renderHome(); setView('memory');
      try { await kvPut(K.mem, S.mem); } catch (e) { toast('مش عارف أحفظ'); }
      publish({ t: 'mem', list: S.mem });
      toast('اللحظة اتحفظت 🤍');
      if (wantPhoto) { S.pendingMemId = mem.id; pickFile('mem'); }
    };
  }

  /* ---------- surprises ---------- */
  function fmtLeft(ms) {
    var d = Math.floor(ms / 86400000), h = Math.floor((ms % 86400000) / 3600000), m = Math.floor((ms % 3600000) / 60000);
    if (d > 0) return 'باقي ' + arNum(d) + ' يوم و' + arNum(h) + ' ساعة';
    if (h > 0) return 'باقي ' + arNum(h) + ' ساعة و' + arNum(m) + ' دقيقة';
    return 'باقي ' + arNum(Math.max(1, m)) + ' دقيقة';
  }
  function renderSurprises() {
    var box = $('#surpriseList');
    if (!S.surprises.length) {
      box.innerHTML = '<div class="empty">مفيش مفاجآت لسه.<br>اكتب رسالة لحد في العيلة… وهتتقفل لحد يوم معين 🎁</div>';
      return;
    }
    var rows = S.surprises.slice().sort(function (a, b) { return (a.unlockAt || 0) - (b.unlockAt || 0); });
    box.innerHTML = rows.map(function (s) {
      var locked = s.unlockAt > Date.now();
      return '<div class="surprise' + (locked ? ' locked' : '') + '">' +
        '<h4><svg class="ic" style="width:17px;height:17px"><use href="#i-' + (locked ? 'lock' : 'gift') + '"/></svg>' +
        esc(s.to ? 'لـ ' + s.to : 'مفاجأة') + '</h4>' +
        '<p class="' + (locked ? 'sp-locked-text' : '') + '">' + esc(s.text) + '</p>' +
        '<div class="sp-meta">' +
        (locked ? '<span class="sp-count">' + fmtLeft(s.unlockAt - Date.now()) + '</span>'
          : '<span class="sp-count">اتفتحت 🎉</span>') +
        '<span>' + esc(s.fromName || '') + ' · ' + esc(fullFmt.format(new Date(s.unlockAt))) + '</span></div></div>';
    }).join('');
  }
  function surpriseSheet() {
    openSheet('<h2>مفاجأة جديدة</h2><p class="sub">رسالة تتقفل لحد يوم معين، ومحدش يشوفها قبله.</p>' +
      '<label class="field"><span>لمين؟</span><input id="spTo" placeholder="ماما" maxlength="30"></label>' +
      '<label class="field"><span>الرسالة</span><textarea id="spText" placeholder="كل سنة وانتي طيبة…" maxlength="600"></textarea></label>' +
      '<label class="field"><span>تفتح يوم</span><input id="spDate" type="date"></label>' +
      '<button class="primary-btn" id="spSave" type="button">اقفل المفاجأة</button>');
    var d = new Date(); d.setDate(d.getDate() + 7);
    $('#spDate').value = d.toISOString().slice(0, 10);
    $('#spSave').onclick = async function () {
      var text = $('#spText').value.trim(), date = $('#spDate').value;
      if (!text || !date) { toast('اكتب الرسالة والتاريخ'); return; }
      var unlockAt = new Date(date + 'T00:00:00').getTime();
      if (unlockAt < Date.now()) unlockAt = Date.now() + 60000;
      var sp = { id: uid(), to: $('#spTo').value.trim(), text: text, unlockAt: unlockAt, from: S.me.id, fromName: S.me.name, ts: Date.now() };
      S.surprises.push(sp); renderSurprises(); renderHome(); closeSheet(); setView('surprise');
      try { await kvPut(K.surprises, S.surprises); } catch (e) { toast('مش عارف أحفظ'); }
      publish({ t: 'surprise', list: S.surprises });
      toast('اتقفلت 🔒');
    };
  }

  /* ---------- stickers ---------- */
  var EMOJI = ['🤍', '😂', '🥹', '😍', '👏', '🎉', '☕', '🌹', '🙏', '😴', '😅', '🤗'];
  function stickerSheet() {
    var custom = S.stickers.map(function (s) {
      return '<button type="button" data-stk="' + esc(s.id) + '"><img data-media="' + esc(s.mediaId) + '" alt="ستيكر"></button>';
    }).join('');
    var emo = EMOJI.map(function (e) {
      return '<button type="button" data-emoji="' + esc(e) + '">' + e + '</button>';
    }).join('');
    openSheet('<h2>الستيكرات</h2><p class="sub">اختار ستيكر يتبعت للعيلة.</p>' +
      '<div class="sticker-grid">' + emo + custom + '</div>' +
      '<button class="ghost-btn" id="studioBtn" type="button">🎨 استوديو الستيكر — اعمل ستيكر من صورة</button>');
    hydrate($('#sheetBody'));
    $('#studioBtn').onclick = stickerStudio;
  }
  function stickerStudio() {
    openSheet('<h2>استوديو الستيكر</h2><p class="sub">صورة + كلمة = ستيكر بتاع العيلة.</p>' +
      '<label class="field"><span>صورة</span><input id="stkFile" type="file" accept="image/*"></label>' +
      '<label class="field"><span>الكلمة</span><input id="stkText" placeholder="بحبكم" maxlength="24"></label>' +
      '<button class="primary-btn" id="stkMake" type="button">اعمل الستيكر</button>');
    $('#stkMake').onclick = async function () {
      var f = $('#stkFile').files[0];
      if (!f) { toast('اختار صورة الأول'); return; }
      var text = $('#stkText').value.trim();
      toast('بنعمل الستيكر…');
      try {
        var blob = await makeSticker(f, text);
        var mid = await putMedia(blob, { w: 512, h: 512, mime: 'image/png' });
        var st = { id: uid(), mediaId: mid, text: text, by: S.me.id, name: S.me.name, ts: Date.now() };
        S.stickers.push(st);
        try { await kvPut(K.stickers, S.stickers); } catch (e) {}
        publish({ t: 'stickers', list: S.stickers });
        closeSheet(); toast('الستيكر جاهز 🎨');
        stickerSheet();
      } catch (e) { toast('مش عارف أعمل الستيكر'); }
    };
  }
  function makeSticker(file, text) {
    return new Promise(function (res, rej) {
      var url = URL.createObjectURL(file);
      var img = new Image();
      img.onload = async function () {
        try { if (document.fonts && document.fonts.ready) await document.fonts.ready; } catch (e) {}
        var c = document.createElement('canvas'); c.width = 512; c.height = 512;
        var ctx = c.getContext('2d');
        var s = Math.max(512 / img.width, 512 / img.height);
        var w = img.width * s, h = img.height * s;
        ctx.drawImage(img, (512 - w) / 2, (512 - h) / 2, w, h);
        if (text) {
          ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
          ctx.font = '800 44px Tajawal, sans-serif';
          ctx.lineWidth = 12; ctx.strokeStyle = 'rgba(0,0,0,.55)';
          ctx.strokeText(text, 256, 452);
          ctx.fillStyle = '#fff';
          ctx.fillText(text, 256, 452);
        }
        URL.revokeObjectURL(url);
        c.toBlob(function (b) { b ? res(b) : rej(new Error('blob')); }, 'image/png');
      };
      img.onerror = rej;
      img.src = url;
    });
  }

  /* ---------- settings ---------- */
  function settingsSheet() {
    var cur = myThemePref();
    var me = S.members.filter(function (m) { return m.id === S.me.id; })[0] || {};
    openSheet('<h2>الإعدادات</h2><p class="sub">لمة العيلة — مكاننا الخاص</p>' +
      '<p class="sec-lbl">ثيمي أنا</p>' +
      '<div class="theme-row">' +
      '<button class="theme-dot' + (cur === 'family' ? ' on' : '') + '" type="button" data-theme-pick="family">زي العيلة</button>' +
      THEME_ORDER.map(function (k) {
        return '<button class="theme-dot' + (cur === k ? ' on' : '') + '" type="button" data-theme-pick="' + k + '">' + THEME_NAMES[k] + '</button>';
      }).join('') + '</div>' +
      '<label class="field"><span>اسمك</span><input id="setName" value="' + esc(S.me.name) + '" maxlength="24"></label>' +
      '<label class="field"><span>حالتك</span><input id="setStatus" placeholder="مثال: مبسوط، مشغول" maxlength="30" value="' + esc(me.status || '') + '"></label>' +
      '<button class="primary-btn" id="setSave" type="button">حفظ</button>' +
      (S.isAdmin
        ? '<button class="ghost-btn" id="setFamilyTheme" type="button">👑 ثيم العيلة للكل</button><button class="ghost-btn" id="setMembers" type="button">👑 إدارة الأعضاء</button>'
        : '<label class="field" style="margin-top:16px"><span>كود المشرف</span><input id="adminCode" placeholder="••••••" inputmode="numeric"></label><button class="ghost-btn" id="adminBtn" type="button">تفعيل صلاحية المشرف</button>') +
      '<button class="ghost-btn" id="setPass" type="button">تغيير الباسورد</button>' +
      '<button class="ghost-btn" id="setLink" type="button">انسخ رابط الدعوة</button>' +
      '<button class="ghost-btn" id="setNotif" type="button">شغّل إشعارات الرسائل</button>' +
      '<button class="ghost-btn" id="setOut" type="button">اطلع من الجهاز ده</button>');
    $$('#sheetBody [data-theme-pick]').forEach(function (b) {
      b.onclick = function () { store.set('myTheme', b.dataset.themePick); refreshTheme(); settingsSheet(); };
    });
    $('#setSave').onclick = function () {
      var n = $('#setName').value.trim();
      if (n) { S.me.name = n; store.set('me', S.me); }
      upsertMe($('#setStatus').value.trim() || 'موجود');
      closeSheet(); renderHome(); L.renderChat(); toast('تمام يا ' + S.me.name);
    };
    if (S.isAdmin) { $('#setFamilyTheme').onclick = familyThemeSheet; $('#setMembers').onclick = membersAdminSheet; }
    else {
      $('#adminBtn').onclick = function () {
        var code = ($('#adminCode').value || '').trim();
        if (code === '801012') {
          S.isAdmin = true; store.set('admin', true);
          var meM = S.members.filter(function (m) { return m.id === S.me.id; })[0];
          if (meM) { meM.admin = true; saveMembers(); }
          closeSheet(); settingsSheet(); toast('أهلاً يا مشرف 👑 — الصلاحية اتحفظت على حسابك');
        }
        else toast('الكود غلط');
      };
    }
    $('#setPass').onclick = changePassSheet;
    $('#setLink').onclick = function () {
      var url = location.origin + location.pathname;
      if (navigator.clipboard) navigator.clipboard.writeText(url).then(function () { toast('الرابط اتنسخ'); }, function () { toast(url); });
      else toast(url);
    };
    $('#setNotif').onclick = function () {
      if (!('Notification' in window)) { toast('المتصفح مش بيدعم الإشعارات'); return; }
      Notification.requestPermission().then(function (p) { toast(p === 'granted' ? 'الإشعارات شغالة' : 'الإشعارات مقفولة من المتصفح'); });
    };
    $('#setOut').onclick = function () { store.del('session'); store.del('me'); store.del('admin'); location.reload(); };
  }

  function familyThemeSheet() {
    openSheet('<h2>ثيم العيلة</h2><p class="sub">التغيير ده هيظهر عند كل أفراد العيلة على طول.</p>' +
      '<div class="theme-row">' + THEME_ORDER.map(function (k) {
        return '<button class="theme-dot" type="button" data-family-theme="' + k + '">' + THEME_NAMES[k] + '</button>';
      }).join('') + '</div>');
    $$('#sheetBody [data-family-theme]').forEach(function (b) {
      b.onclick = async function () {
        var th = b.dataset.familyTheme;
        S.cfg = S.cfg || {}; S.cfg.theme = th;
        try { store.set('myTheme', 'family'); } catch (e) {}
        refreshTheme();
        try { await kvPut(K.cfg, S.cfg); } catch (e) {}
        publish({ t: 'theme', theme: th });
        closeSheet(); toast('ثيم العيلة اتغير للكل 👑');
      };
    });
  }

  async function refreshFamily() {
    try {
      var gs = await kvGet(K.groups);
      if (Array.isArray(gs)) { S.groups = gs; renderGroups(); }
    } catch (e) {}
    try {
      var ms = await kvGet(K.members);
      if (Array.isArray(ms) && ms.length) {
        var localById = {};
        S.members.forEach(function (m) { localById[m.id] = m; });
        ms.forEach(function (m) {
          var loc = localById[m.id];
          if (!loc) return;
          if (!m.admin && loc.admin) m.admin = true;
          if (!m.avatar && loc.avatar) m.avatar = loc.avatar;
          if (!m.reads && loc.reads) m.reads = loc.reads;
          if (!m.muted && loc.muted) m.muted = loc.muted;
        });
        S.members = ms;
        if (L.refreshAdmin) L.refreshAdmin();
        renderHome();
      }
    } catch (e) {}
  }
  function myGroups() {
    return S.groups.filter(function (g) {
      if (S.isAdmin) return true;
      if (g.admin === S.me.id) return true;
      if (!g.members || !g.members.length) return true;
      return g.members.indexOf(S.me.id) >= 0;
    });
  }
  function groupAdmin(g) {
    return g && (g.admin === S.me.id || S.isAdmin);
  }
  function renderGroups() {
    var bar = $('#groupBar');
    if (!bar) return;
    var gs = [{ id: 'all', name: 'العيلة', pic: null }].concat(myGroups());
    var curG = S.groups.filter(function (g) { return g.id === S.curGroup; })[0];
    bar.innerHTML = gs.map(function (g) {
      var on = (S.curGroup || 'all') === g.id;
      var un = unreadCount(g.id);
      return '<button class="gchip' + (on ? ' on' : '') + '" type="button" data-group="' + esc(g.id) + '">' +
        (g.pic ? '<img data-media="' + esc(g.pic) + '" alt="">' : '') + esc(g.name) +
        '<span class="g-badge"' + (un ? '' : ' hidden') + '>' + arNum(un) + '</span></button>';
    }).join('') + (groupAdmin(curG) ? '<button class="gchip" type="button" id="groupCfgChip">⚙ ' + esc(curG.name) + '</button>' : '') +
      (String(S.curGroup || '').indexOf('dm:') === 0
        ? '<button class="gchip on" type="button" data-back-all="1">↩ ' + esc((memberById(String(S.curGroup).slice(3)) || {}).name || 'خاص') + '</button>'
        : '') +
      '<button class="gchip" type="button" id="newGroupChip">＋ مجموعة</button>';
    hydrate(bar);
  }

  function membersPicker(selected) {
    return '<div class="mem-pick">' + S.members.filter(function (m) { return m.id !== S.me.id; }).map(function (m) {
      var on = selected && selected.indexOf(m.id) >= 0;
      return '<label class="mem-item"><input type="checkbox" data-pick="' + esc(m.id) + '"' + (on ? ' checked' : '') + '>' +
        '<span class="adm-av" style="background:' + colorFor(m.name) + '">' + L.avInner(m.id, m.name) + '</span>' +
        '<span>' + esc(m.name) + '</span></label>';
    }).join('') + '</div>';
  }
  function pickedMembers() {
    return $$('#sheetBody [data-pick]').filter(function (i) { return i.checked; }).map(function (i) { return i.dataset.pick; });
  }

  function createGroupSheet() {
    openSheet('<h2>مجموعة جديدة</h2><p class="sub">اختار الأعضاء، وإنت هتبقى مشرف المجموعة.</p>' +
      '<label class="field"><span>اسم المجموعة</span><input id="grpName" placeholder="مثال: تجهيزات الفرح" maxlength="40"></label>' +
      '<button class="ghost-btn" id="grpPic" type="button">' + (S.pendingGroupPic ? 'الصورة اتاختارت ✓ — غيّرها' : 'اختار صورة للمجموعة') + '</button>' +
      '<p class="sec-lbl" style="margin-top:14px">الأعضاء</p>' + membersPicker([]) +
      '<button class="primary-btn" id="grpSave" type="button" style="margin-top:12px">اعمل المجموعة</button>');
    hydrate($('#sheetBody'));
    $('#grpPic').onclick = function () { pickFile('group'); };
    $('#grpSave').onclick = async function () {
      var name = $('#grpName').value.trim();
      if (!name) { toast('اكتب اسم المجموعة'); return; }
      var g = { id: uid(), name: name, admin: S.me.id, adminName: S.me.name, pic: S.pendingGroupPic || null, members: pickedMembers().concat([S.me.id]), created: Date.now() };
      S.pendingGroupPic = null;
      S.groups.push(g); S.curGroup = g.id;
      renderGroups(); L.renderChat(); closeSheet(); setView('chat');
      try { await kvPut(K.groups, S.groups); } catch (e) { toast('مش عارف أحفظ'); }
      publish({ t: 'groups', list: S.groups });
      toast('المجموعة اتعملت 🎉');
    };
  }

  function groupSettingsSheet(g) {
    if (!g) return;
    openSheet('<h2>إعدادات المجموعة</h2><p class="sub">إنت مشرف "' + esc(g.name) + '".</p>' +
      '<label class="field"><span>اسم المجموعة</span><input id="gName" value="' + esc(g.name) + '" maxlength="40"></label>' +
      '<button class="ghost-btn" id="gPic" type="button">' + (g.pic ? 'تغيير صورة المجموعة' : 'اختار صورة للمجموعة') + '</button>' +
      '<p class="sec-lbl" style="margin-top:14px">الأعضاء</p>' + membersPicker(g.members || []) +
      '<button class="primary-btn" id="gSave" type="button" style="margin-top:12px">حفظ</button>' +
      '<button class="ghost-btn" id="gDel" type="button" style="color:var(--danger)">حذف المجموعة</button>');
    hydrate($('#sheetBody'));
    $('#gPic').onclick = function () { pickFile('group', g.id); };
    $('#gSave').onclick = async function () {
      g.name = $('#gName').value.trim() || g.name;
      if (S.pendingGroupPic) { g.pic = S.pendingGroupPic; S.pendingGroupPic = null; }
      g.members = pickedMembers().concat([g.admin]);
      try { await kvPut(K.groups, S.groups); } catch (e) {}
      publish({ t: 'groups', list: S.groups });
      renderGroups(); closeSheet(); toast('اتحفظ');
    };
    $('#gDel').onclick = async function () {
      S.groups = S.groups.filter(function (x) { return x.id !== g.id; });
      if (S.curGroup === g.id) S.curGroup = 'all';
      try { await kvPut(K.groups, S.groups); } catch (e) {}
      publish({ t: 'groups', list: S.groups });
      renderGroups(); L.renderChat(); closeSheet(); toast('المجموعة اتحذفت');
    };
  }

  function membersAdminSheet() {
    var rows = S.members.map(function (m) {
      return '<div class="adm-row"><div class="adm-av" style="background:' + colorFor(m.name) + '">' + L.avInner(m.id, m.name) + '</div>' +
        '<div class="adm-name">' + esc(m.name) + '<span>' + esc(m.status || '') + '</span></div>' +
        (m.id === S.me.id ? '<span class="admin-badge">أنت</span>' :
          '<button class="adm-del" type="button" data-del-member="' + esc(m.id) + '">حذف</button>') + '</div>';
    }).join('');
    openSheet('<h2>إدارة الأعضاء</h2><p class="sub">إنت المشرف — تقدر تشيل أي عضو، والحذف بيشيل حسابه كمان.</p>' + (rows || '<p class="sub">مفيش أعضاء.</p>'));
    hydrate($('#sheetBody'));
    $$('#sheetBody [data-del-member]').forEach(function (b) {
      b.onclick = function () { confirmDeleteMember(b.dataset.delMember); };
    });
  }

  function confirmDeleteMember(id) {
    var m = S.members.filter(function (x) { return x.id === id; })[0];
    if (!m) return;
    openSheet('<h2>تأكيد الحذف</h2><p class="sub">متأكد إنك عايز تشيل "' + esc(m.name) + '" من العيلة؟ هيتمسح حسابه، ومش هيرجع غير لو عمل حساب جديد بالكود.</p>' +
      '<button class="primary-btn" id="delYes" type="button" style="background:var(--danger);box-shadow:none">أيوة، امسحه</button>' +
      '<button class="ghost-btn" id="delNo" type="button">إلغاء</button>');
    $('#delNo').onclick = membersAdminSheet;
    $('#delYes').onclick = async function () {
      S.members = S.members.filter(function (x) { return x.id !== id; });
      saveMembers();
      try {
        var accs = await getAccounts();
        await saveAccounts(accs.filter(function (a) { return a.id !== id; }));
      } catch (e) {}
      publish({ t: 'removed', id: id });
      renderHome(); L.renderChat();
      closeSheet(); toast('العضو اتشال');
    };
  }

  function profileSheet(id) {
    var m = S.members.filter(function (x) { return x.id === id; })[0];
    if (!m) return;
    var mine = m.id === S.me.id;
    var msgs = S.chat.filter(function (x) { return x.by === id; }).length;
    var mems = S.mem.filter(function (x) { return x.by === id; }).length;
    var av = m.avatar ? '<img data-media="' + esc(m.avatar) + '" alt="">' : esc(String(m.name).trim().charAt(0));
    openSheet('<div class="prof"><div class="prof-av" style="background:' + colorFor(m.name) + '">' + av + '</div>' +
      '<h2>' + esc(m.name) + (mine && S.isAdmin ? '<span class="admin-badge">مشرف</span>' : '') + '</h2>' +
      '<p class="sub">' + esc(m.status || 'من العيلة') + '</p>' +
      '<div class="prof-stats"><div><b>' + arNum(msgs) + '</b>رسالة</div><div><b>' + arNum(mems) + '</b>لحظة</div></div>' +
      (mine ? '<button class="primary-btn" id="profPic" type="button">غيّر صورة البروفايل</button>' +
        '<button class="ghost-btn" id="profStatus" type="button">غيّر حالتك</button>'
        : (S.isAdmin ? '<button class="ghost-btn" id="profDel" type="button" style="color:var(--danger)">حذف العضو</button>' : '')) + '</div>');
    hydrate($('#sheetBody'));
    if (mine) {
      $('#profPic').onclick = function () { pickFile('avatar'); };
      $('#profStatus').onclick = statusSheet;
    } else if (S.isAdmin && $('#profDel')) {
      $('#profDel').onclick = function () { confirmDeleteMember(id); };
    }
  }

  function statusSheet() {
    var opts = ['موجود', 'مبسوط', 'مشغول', 'تعبان', 'في الشغل', 'مسافر', 'نايم'];
    openSheet('<h2>حالتك دلوقتي</h2><p class="sub">العيلة تشوف حالتك على البيت.</p>' +
      '<div class="sticker-grid" style="grid-template-columns:repeat(2,1fr)">' +
      opts.map(function (s) { return '<button type="button" data-status="' + esc(s) + '" style="font-size:15px;font-weight:700;aspect-ratio:auto;padding:14px">' + esc(s) + '</button>'; }).join('') +
      '</div>');
    $$('#sheetBody [data-status]').forEach(function (b) {
      b.onclick = function () { upsertMe(b.dataset.status); closeSheet(); renderHome(); toast('حالتك: ' + b.dataset.status); };
    });
  }

  /* ---------- files ---------- */
  function pickFile(mode, memId) {
    S.fileMode = mode;
    if (mode === 'group') S.pendingGroupId = memId || null;
    S.pendingMemId = memId || S.pendingMemId || null;
    var fp = $('#filePicker');
    fp.value = '';
    fp.multiple = mode === 'mem';
    fp.click();
  }
  async function handleFiles(files) {
    var mode = S.fileMode;
    if (!files || !files.length) return;
    toast('بنجهز الصورة…');
    try {
      if (mode === 'chat') {
        var out = await prepareImage(files[0], 1600);
        var mid = await putMedia(out.blob, { w: out.w, h: out.h, mime: out.mime });
        await sendMsg(makeMsg({ media: { id: mid, kind: 'image', w: out.w, h: out.h } }));
        setView('chat');
      } else if (mode === 'mem') {
        var memId = S.pendingMemId;
        var mm = S.mem.filter(function (x) { return x.id === memId; })[0];
        if (!mm) { toast('مش لاقي اللحظة'); return; }
        mm.mediaIds = mm.mediaIds || [];
        for (var i = 0; i < Math.min(files.length, 6); i++) {
          var o = await prepareImage(files[i], 1600);
          var id = await putMedia(o.blob, { w: o.w, h: o.h, mime: o.mime });
          mm.mediaIds.push(id);
        }
        renderMem(); renderHome();
        await kvPut(K.mem, S.mem); publish({ t: 'mem', list: S.mem });
        toast('الصور اتضافت للّحظة 🤍');
      } else if (mode === 'avatar') {
        var a = await prepareImage(files[0], 400);
        var aid = await putMedia(a.blob, { w: a.w, h: a.h, mime: a.mime });
        upsertMe(null);
        var mineM = S.members.filter(function (x) { return x.id === S.me.id; })[0];
        if (mineM) { mineM.avatar = aid; saveMembers(); }
        closeSheet(); renderHome(); L.renderChat(); toast('صورتك اتغيرت 🤍');
      } else if (mode === 'group') {
        var gg = await prepareImage(files[0], 600);
        var gpid = await putMedia(gg.blob, { w: gg.w, h: gg.h, mime: gg.mime });
        S.pendingGroupPic = gpid;
        if (S.pendingGroupId) {
          var g0 = S.groups.filter(function (x) { return x.id === S.pendingGroupId; })[0];
          if (g0) { g0.pic = gpid; S.pendingGroupPic = null; try { await kvPut(K.groups, S.groups); } catch (e) {} publish({ t: 'groups', list: S.groups }); renderGroups(); }
          groupSettingsSheet(g0);
        } else { createGroupSheet(); }
      } else if (mode === 'status') {
        var o3 = await prepareImage(files[0], 1080);
        var id3 = await putMedia(o3.blob, { w: o3.w, h: o3.h, mime: o3.mime });
        S.pendingStatusMedia = id3;
        addStatusSheet();
      } else if (mode === 'album') {
        var o2 = await prepareImage(files[0], 1600);
        var id2 = await putMedia(o2.blob, { w: o2.w, h: o2.h, mime: o2.mime });
        albumAddSheet(id2);
      }
    } catch (e) {
      var code = (e && e.message) || String(e);
      try { console.error('UPLOAD_FAIL', code, e && e.stack, 'mode=' + mode, 'type=' + (files[0] && files[0].type), 'size=' + (files[0] && files[0].size)); } catch (_) {}
      if (code === 'not-image') toast('الملف ده مش صورة');
      else if (code === 'too-big') toast('الصورة كبيرة أوي — جرّب صورة أصغر شوية');
      else toast('حصلت مشكلة في الصورة (' + code.slice(0, 40) + ') — جرّب تاني');
    }
  }

  /* ---------- theme ---------- */
  var TH_KEYS = ['bg','bg2','surface','surface2','ink','muted','line','accent','accent2','accentSoft','gold','goldSoft','bubble','bubbleMe','bubbleMeInk'];
  var THEMES = {
    light:    ['#FBF7F0','#F3EBDD','#FFFFFF','#F5EDE2','#1B1714','#7D7266','#EBE0D2','#0E6B5A','#0A4F43','#E3F0EC','#B8892B','#F7EEDC','#FFFFFF','#0E6B5A','#FFFFFF'],
    dark:     ['#0B100F','#111917','#151D1B','#1D2624','#E9F0EC','#93A29B','#243029','#35C6A6','#22A98A','#14312A','#D9A94A','#2A2417','#1A2421','#1C6B59','#F2FFFB'],
    sand:     ['#F7F0E4','#EFE3D0','#FFFDF8','#F3E8D6','#2A2117','#8A7A63','#E7D8C0','#8A5A2B','#6B431F','#F1E3CB','#B8892B','#F7EEDC','#FFFDF8','#8A5A2B','#FFF9F0'],
    night:    ['#0A1120','#101A2C','#131E33','#1B2842','#E6EDF8','#93A3BD','#22304A','#5B8DEF','#3F6FD8','#16243D','#E0B25A','#2A2417','#16233A','#2F5FC4','#F3F7FF'],
    ramadan:  ['#1A0F2B','#241539','#2C1A45','#3A2358','#F3E9FF','#B6A3D6','#452C68','#E9C46A','#C9A227','#3A2358','#E9C46A','#3A2358','#2C1A45','#7B4FB0','#FFF6E5'],
    eid:      ['#F2FBF6','#E4F4EA','#FFFFFF','#E8F5EC','#12301F','#6E8B79','#D6EBDD','#0F9D58','#0B7C45','#DCF3E5','#C9A227','#FBF3DC','#FFFFFF','#0F9D58','#FFFFFF'],
    adha:     ['#FFFBF2','#F6EEDD','#FFFFFF','#F7F1E4','#2A2118','#8B7C66','#EADFCB','#1F6F4A','#155235','#E6F2EA','#B8892B','#F9EFD9','#FFFFFF','#1F6F4A','#FFFDF8'],
    xmas:     ['#0F1A14','#16261D','#1B2E23','#22392C','#F2FBF5','#A8C3B2','#2C4436','#C62828','#A31F1F','#22392C','#E9C46A','#2C4436','#1B2E23','#B3261E','#FFF6F5'],
    sea:      ['#EFF7FB','#E0EEF6','#FFFFFF','#E7F1F7','#0D2230','#5C7C8F','#D3E4EE','#0B6E8A','#07566B','#DFF0F7','#C08A2E','#F8EEDC','#FFFFFF','#0B6E8A','#FFFFFF'],
    desert:   ['#FBF1E6','#F4E2CC','#FFFDF9','#F6E7D3','#3A2417','#8E7259','#EDD9C0','#C0632B','#9A4A1D','#F8E5D3','#B8892B','#F9EFD9','#FFFDF9','#C0632B','#FFF8F2'],
    rose:     ['#FFF5F7','#FCE7EC','#FFFFFF','#FBE9EE','#3A1520','#9B7080','#F3D6DE','#C2185B','#9C1249','#FBE3EA','#B8892B','#FBF0DE','#FFFFFF','#C2185B','#FFF7FA'],
    mint:     ['#F1FBF6','#E1F5EB','#FFFFFF','#E9F7F0','#0F2A20','#6C8C7C','#D3EDE0','#12A57A','#0C8462','#DFF6EC','#C9A227','#FBF3DC','#FFFFFF','#12A57A','#FFFFFF'],
    lavender: ['#F7F4FD','#EDE7FA','#FFFFFF','#F1ECFB','#241A3A','#7C6E96','#E0D8F2','#6A4BC4','#543AA3','#EDE7FA','#C9A227','#FBF3DC','#FFFFFF','#6A4BC4','#FFFFFF'],
    coffee:   ['#F6F0EA','#EBE0D5','#FFFCF8','#F1E7DC','#2B1D14','#8A7461','#E4D5C6','#6F4E37','#553A28','#F0E4D8','#B8892B','#F9EFD9','#FFFCF8','#6F4E37','#FFF8F2'],
    sunset:   ['#FFF3EA','#FFE3CF','#FFFFFF','#FFEBDC','#3A1D10','#9A6B52','#F8D8C3','#E4572E','#BC3F1C','#FFE6D6','#C9A227','#FBF3DC','#FFFFFF','#E4572E','#FFF8F4'],
    violet:   ['#120A22','#1A0F30','#20143A','#2A1B4A','#F1E9FF','#A996C9','#33245A','#9B5DE5','#7B3FC4','#2A1B4A','#F2C14E','#2A1B4A','#20143A','#7B3FC4','#FBF6FF'],
    emerald:  ['#06120E','#0A1A14','#0E241B','#133026','#E8FBF2','#8FBFA8','#1B3B2E','#2ECC8F','#1FA873','#133026','#E9C46A','#1B3B2E','#0E241B','#1FA873','#F2FFFA'],
    charcoal: ['#121212','#1A1A1A','#1F1F1F','#262626','#F2F2F2','#A0A0A0','#2E2E2E','#FF8A3D','#E06A1F','#262626','#D9A94A','#2E2E2E','#1F1F1F','#E06A1F','#FFF6EF'],
    winter:   ['#F2F7FC','#E3EEF8','#FFFFFF','#EAF2FA','#122436','#6B8499','#D6E6F3','#3A7CA5','#2C6389','#E4F0F9','#9DB2C6','#EEF4FA','#FFFFFF','#3A7CA5','#FFFFFF'],
    spring:   ['#F6FBF1','#E8F5DC','#FFFFFF','#EEF8E6','#1B2A12','#6E8A5C','#DCEBCB','#5C9E31','#487D24','#E9F6DE','#C9A227','#FBF3DC','#FFFFFF','#5C9E31','#FFFFFF']
  };
  var THEME_NAMES = {
    light: 'فاتح', dark: 'ليلي', sand: 'رملي', night: 'أزرق ليلي', ramadan: 'رمضان', eid: 'عيد الفطر',
    adha: 'عيد الأضحى', xmas: 'كريسماس', sea: 'بحر', desert: 'صحراء', rose: 'ورد', mint: 'نعناع',
    lavender: 'لافندر', coffee: 'قهوة', sunset: 'غروب', violet: 'بنفسجي', emerald: 'زمردي',
    charcoal: 'فحمي', winter: 'شتاء', spring: 'ربيع'
  };
  var THEME_ORDER = ['light','dark','sand','night','ramadan','eid','adha','xmas','sea','desert','rose','mint','lavender','coffee','sunset','violet','emerald','charcoal','winter','spring'];

  function applyTheme(t) {
    var v = THEMES[t] || THEMES.light;
    var root = document.documentElement;
    root.setAttribute('data-theme', t === 'dark' ? 'dark' : 'light');
    root.setAttribute('data-skin', t);
    var map = ['--bg','--bg-2','--surface','--surface-2','--ink','--muted','--line','--accent','--accent-2','--accent-soft','--gold','--gold-soft','--bubble','--bubble-me','--bubble-me-ink'];
    for (var i = 0; i < map.length; i++) root.style.setProperty(map[i], v[i]);
    var use = $('#themeBtn use');
    if (use) use.setAttribute('href', t === 'dark' || t === 'night' || t === 'violet' || t === 'emerald' || t === 'charcoal' || t === 'xmas' || t === 'ramadan' ? '#i-sun' : '#i-moon');
    var meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute('content', v[7]);
    store.set('theme', t);
  }

  function toggleTheme() {
    var next = document.documentElement.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
    store.set('myTheme', next);
    refreshTheme();
  }

  function familyTheme() { return (S.cfg && S.cfg.theme) || 'light'; }
  function myThemePref() { return store.get('myTheme', 'family'); }
  function refreshTheme() {
    var my = myThemePref();
    applyTheme(my && my !== 'family' ? my : familyTheme());
  }
  function refreshAdmin() {
    if (!S.me) return;
    var me = S.members.filter(function (m) { return m.id === S.me.id; })[0];
    S.isAdmin = !!(me && me.admin) || !!store.get('admin', false);
  }

  /* ---------- join ---------- */
  function sha256(str) {
    if (window.crypto && crypto.subtle) {
      return crypto.subtle.digest('SHA-256', new TextEncoder().encode(str)).then(function (buf) {
        return Array.prototype.map.call(new Uint8Array(buf), function (b) { return b.toString(16).padStart(2, '0'); }).join('');
      });
    }
    var h = 5381;
    for (var i = 0; i < str.length; i++) h = ((h * 33) ^ str.charCodeAt(i)) >>> 0;
    return Promise.resolve('djb2-' + h.toString(16));
  }
  var ACC_KEY = 'fam-accounts';
  function normPhone(p) {
    var s = String(p || '').replace(/[^\d+]/g, '');
    s = s.replace(/^\+?20/, '0');
    if (s.length === 10) s = '0' + s;
    return s;
  }
  function b64buf(buf) { return btoa(String.fromCharCode.apply(null, new Uint8Array(buf))); }
  function unb64(s) { var bin = atob(s), a = new Uint8Array(bin.length); for (var i = 0; i < bin.length; i++) a[i] = bin.charCodeAt(i); return a; }
  async function hashPass(pass, saltB64) {
    var enc = new TextEncoder();
    var salt = saltB64 ? unb64(saltB64) : crypto.getRandomValues(new Uint8Array(16));
    var key = await crypto.subtle.importKey('raw', enc.encode(pass), 'PBKDF2', false, ['deriveBits']);
    var bits = await crypto.subtle.deriveBits({ name: 'PBKDF2', salt: salt, iterations: 120000, hash: 'SHA-256' }, key, 256);
    return { hash: b64buf(bits), salt: saltB64 || b64buf(salt) };
  }
  async function getAccounts() { var a = await kvGet(ACC_KEY, null); return Array.isArray(a) ? a : []; }
  async function saveAccounts(list) { try { await kvPut(ACC_KEY, list); } catch (e) {} }

  function auErr(msg) {
    var e = $('#auError');
    if (!msg) { e.hidden = true; return; }
    e.textContent = msg; e.hidden = false;
  }

  function authView(mode) {
    var title = mode === 'register' ? 'حساب جديد' : (mode === 'reset' ? 'استرجاع الباسورد' : 'تسجيل الدخول');
    var sub = mode === 'register' ? 'اسمك ورقمك وباسورد، وكود العيلة مرة واحدة.'
      : (mode === 'reset' ? 'رقمك + كود العيلة، وتختار باسورد جديد.'
        : 'برقم موبايلك والباسورد. جلستك هتفضل محفوظة على الجهاز ده.');
    $('#auTitle').textContent = title;
    $('#auSub').textContent = sub;
    auErr('');
    var html = '';
    if (mode === 'register') html += '<label class="field"><span>اسمك</span><input id="auName" placeholder="محمد" maxlength="24"></label>';
    html += '<label class="field"><span>رقم الموبايل</span><input id="auPhone" type="tel" inputmode="tel" placeholder="01xxxxxxxxx" maxlength="16"></label>';
    html += '<label class="field"><span>' + (mode === 'reset' ? 'باسورد جديد' : 'الباسورد') + '</span><input id="auPass" type="password" placeholder="••••••" autocomplete="current-password"></label>';
    if (mode === 'register' || mode === 'reset') html += '<label class="field"><span>كود العيلة</span><input id="auCode" type="password" placeholder="••••••"></label>';
    html += '<button class="primary-btn" id="auGo" type="button">' + (mode === 'register' ? 'اعمل الحساب' : (mode === 'reset' ? 'غيّر الباسورد' : 'دخول')) + '</button>';
    if (mode === 'login') html += '<button class="ghost-btn" id="auToReg" type="button">إنشاء حساب جديد</button><button class="ghost-btn" id="auToReset" type="button">نسيت الباسورد</button>';
    else html += '<button class="ghost-btn" id="auToLogin" type="button">عندي حساب بالفعل</button>';
    $('#authBody').innerHTML = html;
    if (mode === 'login') {
      $('#auGo').onclick = doLogin;
      $('#auToReg').onclick = function () { authView('register'); };
      $('#auToReset').onclick = function () { authView('reset'); };
      $('#auPass').addEventListener('keydown', function (e) { if (e.key === 'Enter') doLogin(); });
    } else if (mode === 'register') {
      $('#auGo').onclick = doRegister;
    } else {
      $('#auGo').onclick = doReset;
    }
    var back = $('#auToLogin');
    if (back) back.onclick = function () { authView('login'); };
  }

  async function showJoin() {
    $('#joinOverlay').hidden = false;
    authView('login');
    try {
      var accs = await getAccounts();
      if (!accs.length) {
        authView('register');
        $('#auSub').textContent = 'أول حساب في العيلة — اكتب كود العيلة مرة واحدة وهيبقى عندك رقم وباسورد.';
      }
    } catch (e) {}
  }

  async function validateSession() {
    try {
      var accs = await getAccounts();
      var ok = accs.some(function (a) { return a.id === S.me.id; });
      if (!ok) {
        store.del('session'); store.del('me');
        S.me = null;
        showJoin();
        return;
      }
    } catch (e) {}
    start();
  }

  function startSession(acc) {
    S.me = { id: acc.id, name: acc.name, phone: acc.phone, color: colorFor(acc.name) };
    store.set('session', S.me);
    $('#joinOverlay').hidden = true;
    start();
  }

  async function doLogin() {
    var phone = normPhone($('#auPhone').value), pass = $('#auPass').value;
    if (phone.length < 10 || !pass) { auErr('اكتب رقمك والباسورد'); return; }
    var btn = $('#auGo'); btn.disabled = true; btn.textContent = 'بندخل…';
    try {
      var accs = await getAccounts();
      var acc = accs.filter(function (a) { return a.phone === phone; })[0];
      if (!acc) { auErr('مفيش حساب بالرقم ده — اعمل حساب جديد'); btn.disabled = false; btn.textContent = 'دخول'; return; }
      var h = await hashPass(pass, acc.salt);
      if (h.hash !== acc.hash) { auErr('الباسورد غلط'); btn.disabled = false; btn.textContent = 'دخول'; return; }
      startSession(acc);
    } catch (e) { auErr('النت مش مساعد، جرّب تاني'); }
    btn.disabled = false;
  }

  async function doRegister() {
    var name = $('#auName').value.trim(), phone = normPhone($('#auPhone').value);
    var pass = $('#auPass').value, code = $('#auCode').value;
    if (!name) { auErr('اكتب اسمك'); return; }
    if (phone.length < 10) { auErr('رقم الموبايل مش كامل'); return; }
    if (pass.length < 6) { auErr('الباسورد ٦ حروف أو أرقام على الأقل'); return; }
    var btn = $('#auGo'); btn.disabled = true; btn.textContent = 'بنعمل الحساب…';
    try {
      var cfg = S.cfg || await kvGet('fam-cfg', null);
      if (!cfg || cfg.passHash !== await sha256(code)) { auErr('كود العيلة غلط'); btn.disabled = false; btn.textContent = 'اعمل الحساب'; return; }
      var accs = await getAccounts();
      if (accs.some(function (a) { return a.phone === phone; })) { auErr('الرقم ده متسجل قبل كده — سجّل دخول'); btn.disabled = false; btn.textContent = 'اعمل الحساب'; return; }
      var h = await hashPass(pass);
      var acc = { id: uid(), name: name, phone: phone, salt: h.salt, hash: h.hash, createdAt: Date.now() };
      accs.push(acc); await saveAccounts(accs);
      S.cfg = cfg;
      startSession(acc);
    } catch (e) { auErr('النت مش مساعد، جرّب تاني'); }
    btn.disabled = false;
  }

  async function doReset() {
    var phone = normPhone($('#auPhone').value), code = $('#auCode').value, pass = $('#auPass').value;
    if (phone.length < 10) { auErr('اكتب رقم الموبايل'); return; }
    if (pass.length < 6) { auErr('الباسورد الجديد ٦ حروف على الأقل'); return; }
    var btn = $('#auGo'); btn.disabled = true; btn.textContent = 'بنغيّر…';
    try {
      var cfg = await kvGet('fam-cfg', null);
      if (!cfg || cfg.passHash !== await sha256(code)) { auErr('كود العيلة غلط'); btn.disabled = false; btn.textContent = 'غيّر الباسورد'; return; }
      var accs = await getAccounts();
      var acc = accs.filter(function (a) { return a.phone === phone; })[0];
      if (!acc) { auErr('مفيش حساب بالرقم ده'); btn.disabled = false; btn.textContent = 'غيّر الباسورد'; return; }
      var h = await hashPass(pass);
      acc.salt = h.salt; acc.hash = h.hash;
      await saveAccounts(accs);
      startSession(acc);
    } catch (e) { auErr('النت مش مساعد، جرّب تاني'); }
    btn.disabled = false;
  }

  function changePassSheet() {
    openSheet('<h2>تغيير الباسورد</h2><p class="sub">اكتب الباسورد القديم والجديد.</p>' +
      '<label class="field"><span>الباسورد الحالي</span><input id="cpOld" type="password"></label>' +
      '<label class="field"><span>الباسورد الجديد</span><input id="cpNew" type="password"></label>' +
      '<button class="primary-btn" id="cpGo" type="button">حفظ</button>');
    $('#cpGo').onclick = async function () {
      var oldp = $('#cpOld').value, np = $('#cpNew').value;
      if (np.length < 6) { toast('الباسورد الجديد ٦ حروف على الأقل'); return; }
      var accs = await getAccounts();
      var acc = accs.filter(function (a) { return a.id === S.me.id; })[0];
      if (!acc) { toast('مش لاقي الحساب'); return; }
      var h0 = await hashPass(oldp, acc.salt);
      if (h0.hash !== acc.hash) { toast('الباسورد القديم غلط'); return; }
      var h = await hashPass(np);
      acc.salt = h.salt; acc.hash = h.hash;
      await saveAccounts(accs);
      closeSheet(); toast('الباسورد اتغير ✅');
    };
  }

  /* ---------- start ---------- */
  async function start() {
    var res = await Promise.all([
      kvGet('fam-cfg', null), kvGet(K.chat, null), kvGet(K.mem, null), kvGet(K.occ, null),
      kvGet(K.members, null), kvGet(K.stickers, null), kvGet(K.surprises, null), kvGet(K.groups, null),
      kvGet(K.accounts, [])
    ]);
    S.accounts = Array.isArray(res[8]) ? res[8] : [];
    S.cfg = res[0] || S.cfg;
    S.chat = [];
    if (res[1] && Array.isArray(res[1].messages)) res[1].messages.forEach(function (m) { S.chat.push(m); });
    S.chat.sort(function (a, b) { return a.ts - b.ts; });
    S.mem = Array.isArray(res[2]) ? res[2] : [];
    S.occ = Array.isArray(res[3]) ? res[3] : [];
    var cachedMembers = store.get('membersCache', null);
    if (Array.isArray(res[4])) { S.members = res[4]; store.set('membersCache', res[4]); }
    else if (Array.isArray(cachedMembers)) S.members = cachedMembers;
    S.stickers = Array.isArray(res[5]) ? res[5] : [];
    S.surprises = Array.isArray(res[6]) ? res[6] : [];
    S.groups = Array.isArray(res[7]) ? res[7] : [];
    refreshAdmin();
    refreshTheme();
    renderGroups();
    upsertMe(null);
    if (!Array.isArray(res[4]) || !res[4].length) {
      setTimeout(async function () {
        var r = await L.kvGetStrict(K.members);
        if (r.ok && Array.isArray(r.value) && r.value.length) { S.members = r.value; store.set('membersCache', r.value); renderHome(); L.renderChat(); }
      }, 2000);
    }
    L.renderChat(true); renderMem(); renderOcc(); renderSurprises(); renderHome(); renderStatus(); loadStatus();
    L.renderPresence && L.renderPresence();
    L.setConn(false);
    L.connect ? L.connect() : null;
    setInterval(function () { if (L.renderPresence) L.renderPresence(); if (S.view === 'home') renderHome(); }, 60000);
    setInterval(function () { if (S.view === 'surprise') renderSurprises(); }, 30000);
  }

  /* ---------- wiring ---------- */
  function wire() {
    $$('.tab').forEach(function (t) { t.onclick = function () { setView(t.dataset.goto); }; });
    $('#themeBtn').onclick = toggleTheme;
    if ($('#notifBtn')) $('#notifBtn').onclick = notifSheet;
    renderNotifBadge();
    $('#settingsBtn').onclick = settingsSheet;
    $('#statusBtn').onclick = statusSheet;
    $('#addOccBtn').onclick = occasionSheet;
    $('#addMemBtn').onclick = memorySheet;
    $('#addSurpriseBtn').onclick = surpriseSheet;
    $('#albumBack').onclick = function () { setView('occ'); };
    $('#albumAdd').onclick = function () { if (S.albumId) pickFile('album'); };
    $('#photoBtn').onclick = function () { pickFile('chat'); };
    $('#stickerBtn').onclick = stickerSheet;
    $('#micBtn').onclick = function () { if (rec_active()) L.stopRec(true); else L.startRec(); };
    $('#recSend').onclick = function () { L.stopRec(true); };
    $('#recCancel').onclick = function () { L.stopRec(false); };
    $('#replyCancel').onclick = function () { L.clearReply(); };

    $('#composer').onsubmit = async function (e) {
      e.preventDefault();
      var ta = $('#msgInput');
      var text = ta.value.trim();
      if (!text) return;
      ta.value = ''; autoGrow(ta);
      await sendMsg(makeMsg({ text: text }));
    };
    var ta = $('#msgInput');
    ta.addEventListener('input', function () { autoGrow(ta); sendTyping(); });
    if ($('#chatsListBtn')) $('#chatsListBtn').onclick = function () { renderChatsList(); };
    if ($('#chatSearchBtn')) $('#chatSearchBtn').onclick = searchSheet;
    ta.addEventListener('keydown', function (e) {
      if (e.key === 'Enter' && !e.shiftKey && window.innerWidth > 720) { e.preventDefault(); $('#composer').requestSubmit(); }
    });
    function autoGrow(el) { el.style.height = 'auto'; el.style.height = Math.min(120, el.scrollHeight) + 'px'; }

    $('#filePicker').onchange = function (e) { handleFiles(e.target.files); };

    $('#chatList').addEventListener('click', function (e) {
      var v = e.target.closest('.voice');
      if (v) { L.toggleVoice(v); return; }
      var msg = e.target.closest('.msg');
      if (!msg) return;
      var m = S.chat.filter(function (x) { return x.id === msg.dataset.mid; })[0];
      if (m && m.by !== 'sys') msgMenu(m);
    });

    $('#groupBar').addEventListener('click', function (e) {
      if (e.target.closest('[data-back-all]')) { S.curGroup = 'all'; S.search = ''; renderGroups(); L.renderChat(true); markRead('all'); return; }
      if (e.target.closest('#newGroupChip')) { createGroupSheet(); return; }
      if (e.target.closest('#groupCfgChip')) {
        var cg = S.groups.filter(function (x) { return x.id === S.curGroup; })[0];
        groupSettingsSheet(cg); return;
      }
      var c = e.target.closest('[data-group]');
      if (c) { S.curGroup = c.dataset.group; S.search = ''; renderGroups(); L.renderChat(true); markRead(S.curGroup); }
    });
    $('#homeCards').addEventListener('click', function (e) {
      var c = e.target.closest('[data-goto]');
      if (c) setView(c.dataset.goto);
    });
    $('#membersList').addEventListener('click', function (e) {
      var m = e.target.closest('[data-member]');
      if (!m) return;
      profileSheet(m.dataset.member);
    });
    $('#occList').addEventListener('click', function (e) {
      var c = e.target.closest('[data-album]');
      if (c) openAlbum(c.dataset.album);
    });
    $('#albumGrid').addEventListener('click', async function (e) {
      var t = e.target.closest('[data-pic]');
      if (!t) return;
      var url = await getMedia(t.dataset.pic);
      if (!url) return;
      $('#lbImg').src = url; $('#lbCaption').textContent = t.dataset.cap || '';
      $('#lightbox').hidden = false;
    });
    $('#sheetBody').addEventListener('click', async function (e) {
      var st = e.target.closest('[data-stk]');
      if (st) {
        var s = S.stickers.filter(function (x) { return x.id === st.dataset.stk; })[0];
        if (s) { closeSheet(); await sendMsg(makeMsg({ sticker: { mediaId: s.mediaId } })); setView('chat'); }
        return;
      }
      var em = e.target.closest('[data-emoji]');
      if (em) { closeSheet(); await sendMsg(makeMsg({ sticker: { emoji: em.dataset.emoji } })); setView('chat'); }
    });
    $('#lbClose').onclick = function () { $('#lightbox').hidden = true; $('#lbImg').src = ''; };
    $('#lightbox').onclick = function (e) { if (e.target.id === 'lightbox') { $('#lightbox').hidden = true; $('#lbImg').src = ''; } };
    $('#sheetOverlay').onclick = function (e) { if (e.target.id === 'sheetOverlay') closeSheet(); };
    document.addEventListener('visibilitychange', function () {
      if (!document.hidden) { syncAll(); if (L.announce) L.announce(); }
    });
    window.addEventListener('online', function () { if (L.connect) L.connect(); });
  }
  async function syncAll() {
    try {
      var res = await Promise.all([kvGet(K.cfg, null), kvGet(K.members, null), kvGet(K.groups, null), kvGet(K.mem, null), kvGet(K.occ, null)]);
      if (res[0] && res[0].theme) applyTheme(res[0].theme);
      if (Array.isArray(res[1])) { S.members = res[1]; renderHome(); L.renderChat(); }
      if (Array.isArray(res[2])) { S.groups = res[2]; renderGroups(); }
      if (Array.isArray(res[3])) { S.mem = res[3]; renderMem(); }
      if (Array.isArray(res[4])) { S.occ = res[4]; renderOcc(); }
      if (L.syncChat) L.syncChat();
    } catch (e) {}
  }

  function rec_active() { return !!$('#recBar') && !$('#recBar').hidden; }

  /* ---------- boot ---------- */
  function boot() {
    refreshTheme();
    wire();
    var cw = $('#composerWrap');
    if (cw && S.view !== 'chat') cw.style.display = 'none';
    S.me = store.get('session', null) || store.get('me', null);
    if (!S.me) { showJoin(); return; }
    start();
  }
  L.renderMem = renderMem; L.renderHome = renderHome; L.renderOcc = renderOcc;

  /* ---------- read state, unread, typing, message menu ---------- */

  async function patchMember(id, patch) {
    try {
      var fresh = await kvGet(K.members, null);
      var list = Array.isArray(fresh) ? fresh : S.members.slice();
      var hit = null;
      for (var i = 0; i < list.length; i++) if (list[i].id === id) hit = list[i];
      if (!hit) {
        hit = S.members.filter(function (m) { return m.id === id; })[0];
        if (!hit) return;
        list.push(hit);
      }
      Object.keys(patch).forEach(function (k) { hit[k] = patch[k]; });
      S.members = list;
      try { store.set('membersCache', list); } catch (e) {}
      await kvPut(K.members, list);
      publish({ t: 'members', list: list });
    } catch (e) {}
  }

  function myMember() { for (var i = 0; i < S.members.length; i++) if (S.members[i].id === S.me.id) return S.members[i]; return null; }
  function msgsFor(gid) {
    gid = gid || 'all';
    return S.chat.filter(function (m) {
      if (m.by === 'sys' || m.del) return false;
      if (m.dm && m.dm.indexOf(S.me.id) < 0) return false;
      if (m.hiddenFor && m.hiddenFor.indexOf(S.me.id) >= 0) return false;
      return chatKeyOf(m) === gid;
    });
  }
  function dmPeers() {
    var out = [], seen = {};
    S.chat.forEach(function (m) {
      if (!m.dm || m.dm.indexOf(S.me.id) < 0) return;
      var other = m.dm[0] === S.me.id ? m.dm[1] : m.dm[0];
      if (!seen[other]) { seen[other] = 1; out.push(other); }
    });
    return out;
  }
  function memberById(id) { return S.members.filter(function (m) { return m.id === id; })[0]; }
  function participantsCount(m) {
    if (m.dm) return 2;
    if (m.g) { var g = groupOf(m.g); return g && g.members ? g.members.length : S.members.length; }
    return S.members.length;
  }
  function viewersCount(m) { return (m.views || []).length; }
  function canDeleteForAll(m) { return viewersCount(m) <= participantsCount(m) / 2; }
  function lastReadTs(gid) {
    var mm = myMember();
    return (mm && mm.reads && mm.reads[gid || 'all']) || 0;
  }
  function unreadCount(gid) {
    var lr = lastReadTs(gid);
    return msgsFor(gid).filter(function (m) { return m.ts > lr && m.by !== S.me.id; }).length;
  }
  function totalUnread() {
    var n = unreadCount('all');
    myGroups().forEach(function (g) { n += unreadCount(g.id); });
    return n;
  }
  function markRead(gid) {
    gid = gid || 'all';
    var mm = myMember(); if (!mm) return;
    mm.reads = mm.reads || {};
    var newest = msgsFor(gid).reduce(function (a, m) { return Math.max(a, m.ts); }, 0);
    if ((mm.reads[gid] || 0) >= newest) return;
    mm.reads[gid] = Date.now();
    try { store.set('membersCache', S.members); } catch (e) {}
    patchMember(S.me.id, { reads: mm.reads });
    publish({ t: 'read', by: S.me.id, g: gid, ts: mm.reads[gid] });
    renderGroupBadges();
  }
  function renderGroupBadges() {
    var n = totalUnread();
    var hd = $('#hdBadge');
    if (hd) { hd.textContent = arNum(n); hd.hidden = !n; }
    var tab = $('.tab[data-goto="chat"]');
    if (tab) tab.classList.toggle('has-new', n > 0);
    $$('#groupBar [data-group]').forEach(function (c) {
      var b = c.querySelector('.g-badge');
      if (!b) return;
      var k = unreadCount(c.dataset.group);
      b.textContent = arNum(k); b.hidden = !k;
    });
  }

  var typingSent = 0;
  function sendTyping() {
    var now = Date.now();
    if (now - typingSent < 2500) return;
    typingSent = now;
    publish({ t: 'typing', by: S.me.id, name: S.me.name, g: S.curGroup || 'all' });
  }
  function renderTyping() {
    var bar = $('#typingBar'); if (!bar) return;
    var now = Date.now(), names = [];
    Object.keys(S.typing).forEach(function (k) {
      var v = S.typing[k];
      if (now - v.ts > 6000) { delete S.typing[k]; return; }
      if ((v.g || 'all') !== (S.curGroup || 'all')) return;
      names.push(v.name);
    });
    if (!names.length) { bar.hidden = true; return; }
    bar.hidden = false;
    bar.textContent = names.slice(0, 2).join(' و ') + ' بيكتب…';
  }
  setInterval(function () { if (Object.keys(S.typing).length) renderTyping(); }, 2500);

  function saveChatNow() {
    kvPut(K.chat, { messages: S.chat.slice(-300), updatedAt: Date.now() }).catch(function () {});
  }

  async function deleteSheet(m) {
    try {
      var fresh = await kvGet(K.members, null);
      if (Array.isArray(fresh) && fresh.length) S.members = fresh;
    } catch (e) {}
    var allOk = canDeleteForAll(m);
    var seenN = viewersCount(m), totN = participantsCount(m);
    openSheet('<h2>حذف الرسالة</h2>' +
      (allOk
        ? '<p class="sub">شافها ' + arNum(seenN) + ' من ' + arNum(totN) + ' — ينفع تحذفها للجميع.</p>' +
          '<button class="primary-btn" id="delAll" type="button" style="background:var(--danger)">احذف للجميع</button>'
        : '<p class="sub">شافها ' + arNum(seenN) + ' من ' + arNum(totN) + ' — كتر من النص، فمينفعش تحذفها للجميع.</p>') +
      '<button class="ghost-btn" id="delMe" type="button">احذفها عندي بس</button>' +
      '<button class="ghost-btn" id="delNo" type="button">رجوع</button>');
    $('#delNo').onclick = closeSheet;
    if ($('#delAll')) $('#delAll').onclick = function () {
      m.del = true; m.text = ''; m.media = null; m.sticker = null; m.delAllBy = S.me.id; m.delTs = Date.now();
      saveChatNow(); publish({ t: 'msg', m: m }); L.renderChat(); closeSheet(); toast('اتحذفت للجميع');
    };
    $('#delMe').onclick = function () {
      m.hiddenFor = (m.hiddenFor || []).concat([S.me.id]);
      saveChatNow(); publish({ t: 'msg', m: m }); L.renderChat(); closeSheet(); toast('اتحذفت عندك');
    };
  }

  function msgMenu(m) {
    if (!m || m.by === 'sys') return;
    var starred = m.stars && m.stars.indexOf(S.me.id) >= 0;
    var mine = m.by === S.me.id;
    var canDel = mine || S.isAdmin;
    openSheet('<h2>الرسالة</h2><p class="sub">' + esc(m.name || '') + ' · ' + fmtTime(m.ts) + '</p>' +
      '<div class="mm-prev">' + esc((m.text || (m.sticker ? 'ستيكر' : (m.media ? (m.media.kind === 'voice' ? 'فويس' : 'صورة') : ''))).slice(0, 140)) + '</div>' +
      '<button class="primary-btn" id="mmReply" type="button">رد</button>' +
      '<button class="ghost-btn" id="mmStar" type="button">' + (starred ? '★ شيل النجمة' : '☆ نجمة (حفظ)') + '</button>' +
      (m.text ? '<button class="ghost-btn" id="mmCopy" type="button">انسخ النص</button>' : '') +
      (canDel ? '<button class="ghost-btn" id="mmDel" type="button" style="color:var(--danger)">احذف الرسالة</button>' : ''));
    $('#mmReply').onclick = function () { setReply(m); closeSheet(); };
    $('#mmStar').onclick = function () {
      m.stars = m.stars || [];
      var at = m.stars.indexOf(S.me.id);
      if (at >= 0) m.stars.splice(at, 1); else m.stars.push(S.me.id);
      saveChatNow(); publish({ t: 'msg', m: m }); L.renderChat(); closeSheet();
      toast(at >= 0 ? 'شيلنا النجمة' : 'اتحفظت في المحفوظات ★');
    };
    if ($('#mmCopy')) $('#mmCopy').onclick = function () {
      try { navigator.clipboard.writeText(m.text); toast('اتنسخ'); } catch (e) { toast('مش عارف أنسخ'); }
      closeSheet();
    };
    if ($('#mmDel')) $('#mmDel').onclick = function () { deleteSheet(m); };
  }

  /* ---------- chats list (WhatsApp style) ---------- */
  function groupOf(gid) { return S.groups.filter(function (g) { return g.id === gid; })[0]; }
  function isMuted(gid) { var mm = myMember(); return !!(mm && mm.muted && mm.muted.indexOf(gid) >= 0); }
  function toggleMute(gid) {
    var mm = myMember(); if (!mm) return;
    mm.muted = mm.muted || [];
    var at = mm.muted.indexOf(gid);
    if (at >= 0) mm.muted.splice(at, 1); else mm.muted.push(gid);
    try { store.set('membersCache', S.members); } catch (e) {}
    patchMember(S.me.id, { muted: mm.muted });
    renderChatsList(); toast(at >= 0 ? 'اتفتح الصوت' : 'اتكتم 🔕');
  }
  function lastMsgOf(gid) {
    var ms = msgsFor(gid);
    return ms.length ? ms[ms.length - 1] : null;
  }
  function previewOf(m) {
    if (!m) return 'لسه مفيش رسايل';
    if (m.del) return 'رسالة اتحذفت';
    if (m.sticker) return 'ستيكر';
    if (m.media) return m.media.kind === 'voice' ? '🎤 فويس' : '📷 صورة';
    return m.text || '';
  }
  function renderChatsList() {
    var rows = [{ id: 'all', name: 'العيلة', pic: null }].concat(myGroups());
    var dms = dmPeers().map(function (id) {
      var mm = memberById(id) || { name: 'عضو', id: id };
      return { id: 'dm:' + id, name: mm.name, pic: mm.avatar || null, dm: true };
    });
    rows = rows.concat(dms);
    var dms = dmPeers().map(function (id) {
      var mm = memberById(id) || { name: 'عضو', id: id };
      return { id: 'dm:' + id, name: mm.name, pic: mm.avatar || null, dm: true };
    });
    var html = rows.map(function (g) {
      var last = lastMsgOf(g.id), un = unreadCount(g.id), muted = isMuted(g.id);
      var av = g.pic ? '<img data-media="' + esc(g.pic) + '" alt="">' : esc(String(g.name).trim().charAt(0));
      return '<div class="cl-row" data-chat="' + esc(g.id) + '">' +
        '<div class="cl-av" style="background:' + colorFor(g.name) + '">' + av + '</div>' +
        '<div class="cl-mid"><div class="cl-name">' + esc(g.name) + '</div>' +
        '<div class="cl-prev">' + (last ? esc(last.by === S.me.id ? 'إنت: ' : (last.name ? last.name + ': ' : '')) + esc(previewOf(last)) : 'ابدأ الكلام') + '</div></div>' +
        '<div class="cl-end"><div class="cl-time">' + (last ? fmtTime(last.ts) : '') + '</div>' +
        (un ? '<span class="cl-badge">' + arNum(un) + '</span>' : '') +
        '<button class="cl-bell" data-mute="' + esc(g.id) + '" type="button">' + (muted ? '🔕' : '🔔') + '</button></div></div>';
    }).join('');
    openSheet('<h2>المحادثات</h2><p class="sub">جروبات العيلة والكلام الخاص</p>' +
      '<button class="primary-btn" id="newDmBtn" type="button" style="margin-bottom:10px">＋ محادثة خاصة</button>' +
      '<div class="cl-list">' + html + '</div>');
    if ($('#newDmBtn')) $('#newDmBtn').onclick = function () {
      var others = S.members.filter(function (m) { return m.id !== S.me.id; });
      openSheet('<h2>محادثة خاصة</h2><p class="sub">اختار مين تحب تكلمه لوحده</p><div class="cl-list">' +
        others.map(function (m) {
          return '<div class="cl-row" data-dm="' + esc(m.id) + '"><div class="cl-av" style="background:' + colorFor(m.name) + '">' + L.avInner(m.id, m.name) + '</div>' +
            '<div class="cl-mid"><div class="cl-name">' + esc(m.name) + '</div><div class="cl-prev">' + esc(m.status || 'من العيلة') + '</div></div></div>';
        }).join('') + '</div>');
      hydrate($('#sheetBody'));
      $$('#sheetBody [data-dm]').forEach(function (r) {
        r.onclick = function () {
          S.curGroup = 'dm:' + r.dataset.dm; S.search = ''; closeSheet(); renderGroups(); L.renderChat(true); markRead(S.curGroup); setView('chat');
        };
      });
    };
    hydrate($('#sheetBody'));
    $$('#sheetBody .cl-row').forEach(function (r) {
      r.onclick = function (e) {
        if (e.target.closest('[data-mute]')) return;
        S.curGroup = r.dataset.chat; S.search = '';
        renderGroups(); L.renderChat(true); markRead(S.curGroup); closeSheet(); setView('chat');
      };
    });
    $$('#sheetBody [data-mute]').forEach(function (b) {
      b.onclick = function (e) { e.stopPropagation(); toggleMute(b.dataset.mute); };
    });
  }

  /* ---------- search ---------- */
  function searchSheet() {
    openSheet('<h2>بحث في الكلام</h2><label class="field"><input id="srchQ" placeholder="اكتب كلمة…"></label><div class="srch-res" id="srchRes"></div>');
    var run = function () {
      var q = ($('#srchQ').value || '').trim().toLowerCase();
      var box = $('#srchRes');
      if (!q) { box.innerHTML = ''; return; }
      var hits = S.chat.filter(function (m) { return m.by !== 'sys' && !m.del && String(m.text || '').toLowerCase().indexOf(q) >= 0; }).slice(-40).reverse();
      box.innerHTML = hits.length ? hits.map(function (m) {
        var g = m.g ? (groupOf(m.g) || {}).name : 'العيلة';
        return '<div class="srch-row" data-sg="' + esc(m.g || 'all') + '"><b>' + esc(m.name || '') + '</b><span class="srch-g">' + esc(g || '') + '</span><div>' + esc((m.text || '').slice(0, 120)) + '</div><i>' + fmtTime(m.ts) + '</i></div>';
      }).join('') : '<p class="sub">مفيش نتايج</p>';
      $$('#sheetBody .srch-row').forEach(function (r) {
        r.onclick = function () { S.curGroup = r.dataset.sg; S.search = ''; renderGroups(); L.renderChat(true); markRead(S.curGroup); closeSheet(); setView('chat'); };
      });
    };
    $('#srchQ').oninput = run;
    setTimeout(function () { var i = $('#srchQ'); if (i) i.focus(); }, 120);
  }

  /* ---------- incoming notification (mute aware) ---------- */
  function onIncoming(m) {
    var g = chatKeyOf(m);
    renderGroupBadges();
    renderChatsListIfOpen();
    if (isMuted(g)) return;
    var gname = g === 'all' ? 'العيلة' : (g.indexOf('dm:') === 0 ? ((memberById(g.slice(3)) || {}).name || 'خاص') : ((groupOf(g) || {}).name || 'جروب'));
    pushNotif({ icon: g.indexOf('dm:') === 0 ? '✉️' : '💬', title: (m.name || 'حد') + ' · ' + gname, body: String(previewOf(m)).slice(0, 80), chat: g });
    if (S.view === 'chat' && (S.curGroup || 'all') === g && !document.hidden) { markRead(g); return; }
    var gname = g === 'all' ? 'العيلة' : ((groupOf(g) || {}).name || 'جروب');
    toast((m.name || 'حد') + ' في ' + gname + ': ' + String(previewOf(m)).slice(0, 60));
    if (L.markTab) L.markTab('chat');
  }
  function renderChatsListIfOpen() {
    if ($('#sheetBody') && $('#sheetBody').querySelector('.cl-list')) renderChatsList();
  }


  /* ---------- status / stories (24h) ---------- */
  function liveStatus() {
    var cut = Date.now() - 24 * 3600 * 1000;
    return (S.status || []).filter(function (s) { return s && s.ts > cut; });
  }
  function statusSeen(s) { return !!(s.views && s.views.indexOf(S.me.id) >= 0); }
  function renderStatus() {
    var strip = $('#statusStrip'); if (!strip) return;
    var list = liveStatus();
    var mine = list.filter(function (s) { return s.by === S.me.id; });
    var others = list.filter(function (s) { return s.by !== S.me.id; });
    var html = '<div class="st-item" data-add="1"><div class="st-ring add"><div class="st-av">＋</div></div><span>حالتك</span></div>';
    if (mine.length) html += '<div class="st-item" data-st="' + esc(mine[mine.length - 1].id) + '"><div class="st-ring seen"><div class="st-av" style="background:' + colorFor(S.me.name) + '">' + esc(String(S.me.name).trim().charAt(0)) + '</div></div><span>حالتك (' + arNum(mine.length) + ')</span></div>';
    others.forEach(function (s) {
      var un = !statusSeen(s);
      html += '<div class="st-item" data-st="' + esc(s.id) + '"><div class="st-ring' + (un ? ' un' : ' seen') + '">' +
        '<div class="st-av" style="background:' + colorFor(s.name) + '">' + L.avInner(s.by, s.name) + '</div></div>' +
        '<span>' + esc(s.name) + '</span></div>';
    });
    strip.innerHTML = html;
    hydrate(strip);
    $$('#statusStrip .st-item').forEach(function (el) {
      el.onclick = function () {
        if (el.dataset.add) { addStatusSheet(); return; }
        var id = el.dataset.st;
        var cur = liveStatus().filter(function (x) { return x.id === id; })[0];
        if (!cur) return;
        var all = liveStatus().filter(function (s) { return s.by === cur.by; });
        openStatusViewer(all, id);
      };
    });
  }

  function addStatusSheet() {
    openSheet('<h2>حالتك</h2><p class="sub">بتفضل ٢٤ ساعة وتظهر لكل العيلة.</p>' +
      '<label class="field"><span>كلام</span><textarea id="stText" rows="3" maxlength="200" placeholder="اكتب حاجة…"></textarea></label>' +
      '<button class="ghost-btn" id="stPic" type="button">' + (S.pendingStatusMedia ? 'الصورة اتاختارت ✓ — غيّرها' : 'أو اختار صورة') + '</button>' +
      '<button class="primary-btn" id="stSave" type="button" style="margin-top:12px">انشر الحالة</button>');
    $('#stPic').onclick = function () { pickFile('status'); };
    $('#stSave').onclick = async function () {
      var txt = ($('#stText').value || '').trim();
      if (!txt && !S.pendingStatusMedia) { toast('اكتب حاجة أو اختار صورة'); return; }
      var st = { id: uid(), by: S.me.id, name: S.me.name, text: txt, mediaId: S.pendingStatusMedia || null, ts: Date.now(), views: [S.me.id] };
      S.pendingStatusMedia = null;
      S.status = liveStatus().concat([st]);
      renderStatus(); closeSheet();
      try { await kvPut(K.status, S.status); } catch (e) {}
      publish({ t: 'status', list: S.status });
      toast('الحالة اتنشرت ✨');
    };
  }

  function openStatusViewer(list, startId) {
    if (!list.length) return;
    var idx = 0;
    for (var i = 0; i < list.length; i++) if (list[i].id === startId) idx = i;
    var ov = document.createElement('div');
    ov.className = 'st-viewer';
    document.body.appendChild(ov);
    function draw() {
      var s = list[idx];
      if (!s) { ov.remove(); return; }
      var mine = s.by === S.me.id;
      ov.innerHTML = '<div class="st-top"><div class="st-who"><b>' + esc(s.name) + '</b><span>' + fmtTime(s.ts) + '</span></div>' +
        '<div class="st-top-actions">' + (mine ? '<button class="st-del" type="button">🗑</button>' : '') +
        '<button class="st-x" type="button">✕</button></div></div>' +
        '<div class="st-body">' + (s.mediaId ? '<img data-media="' + esc(s.mediaId) + '" alt="">' : '') +
        (s.text ? '<div class="st-txt">' + esc(s.text) + '</div>' : '') + '</div>' +
        '<div class="st-foot">' + (mine ? '<span class="st-views">👁 ' + arNum((s.views || []).length) + ' شافوها</span>' : '<span class="st-views">' + arNum(idx + 1) + ' من ' + arNum(list.length) + '</span>') + '</div>' +
        '<div class="st-nav"><button class="st-prev" type="button">‹</button><button class="st-next" type="button">›</button></div>';
      hydrate(ov);
      ov.querySelector('.st-x').onclick = function () { ov.remove(); };
      if (mine && ov.querySelector('.st-del')) ov.querySelector('.st-del').onclick = function (e) {
        e.stopPropagation();
        S.status = (S.status || []).filter(function (x) { return x.id !== s.id; });
        kvPut(K.status, S.status).catch(function () {});
        publish({ t: 'status', list: S.status });
        renderStatus(); ov.remove(); toast('الحالة اتحذفت');
      };
      if (mine && ov.querySelector('.st-views')) ov.querySelector('.st-views').onclick = function (e) {
        e.stopPropagation();
        var names = (s.views || []).map(function (id) {
          if (id === S.me.id) return 'إنت';
          var m = S.members.filter(function (x) { return x.id === id; })[0];
          return m ? m.name : 'عضو';
        });
        openSheet('<h2>مين شاف حالتك</h2><p class="sub">' + arNum(names.length) + ' من العيلة</p>' +
          '<div class="who-saw">' + names.map(function (n) { return '<span>' + esc(n) + '</span>'; }).join('') + '</div>');
      };
      ov.querySelector('.st-prev').onclick = function (e) { e.stopPropagation(); if (idx > 0) idx--; draw(); };
      ov.querySelector('.st-next').onclick = function (e) { e.stopPropagation(); idx++; if (idx >= list.length) { ov.remove(); return; } draw(); };
      ov.querySelector('.st-body').onclick = function () { idx++; if (idx >= list.length) { ov.remove(); return; } draw(); };
      if (!mine) markStatusSeen(s);
    }
    draw();
  }

  function markStatusSeen(s) {
    if (statusSeen(s)) return;
    s.views = (s.views || []).concat([S.me.id]);
    kvPut(K.status, liveStatus()).catch(function () {});
    publish({ t: 'status', list: liveStatus() });
    renderStatus();
  }

  function noteNewStatus(s) {
    if (!s || s.by === S.me.id) return;
    if ((S.status || []).some(function (x) { return x.id === s.id; })) return;
    pushNotif({ icon: '📸', title: (s.name || 'حد') + ' نشر حالة', body: (s.text || 'صورة').slice(0, 60), chat: null });
  }

  async function loadStatus() {
    try { var st = await kvGet(K.status, []); if (Array.isArray(st)) { S.status = st; renderStatus(); } } catch (e) {}
  }


  /* ---------- in-app notifications ---------- */
  function notifs() { return store.get('notifs', []) || []; }
  function saveNotifs(list) { store.set('notifs', list.slice(-60)); renderNotifBadge(); }
  function pushNotif(n) {
    var list = notifs();
    list.push(Object.assign({ ts: Date.now(), read: false }, n));
    saveNotifs(list);
  }
  function renderNotifBadge() {
    var b = $('#notifBadge'); if (!b) return;
    var un = notifs().filter(function (n) { return !n.read; }).length;
    b.textContent = arNum(un); b.hidden = !un;
  }
  function notifSheet() {
    var list = notifs().slice().reverse();
    openSheet('<h2>الإشعارات</h2><p class="sub">آخر اللي حصل في البيت</p>' +
      (list.length ? '<div class="nf-list">' + list.map(function (n, i) {
        return '<div class="nf-row' + (n.read ? '' : ' un') + '" data-nf="' + i + '">' +
          '<span class="nf-ic">' + (n.icon || '💬') + '</span>' +
          '<span class="nf-txt"><b>' + esc(n.title || '') + '</b><span>' + esc(n.body || '') + '</span></span>' +
          '<span class="nf-time">' + fmtTime(n.ts) + '</span></div>';
      }).join('') + '</div>' : '<p class="sub">مفيش إشعارات لسه</p>'));
    $$('#sheetBody [data-nf]').forEach(function (row) {
      row.onclick = function () {
        var n = list[+row.dataset.nf];
        var all = notifs().map(function (x) { return Object.assign({}, x, { read: true }); });
        saveNotifs(all);
        if (n && n.chat) { S.curGroup = n.chat; S.search = ''; closeSheet(); renderGroups(); L.renderChat(true); markRead(n.chat); setView('chat'); }
        else closeSheet();
      };
    });
    saveNotifs(notifs().map(function (x) { return Object.assign({}, x, { read: true }); }));
  }

  L.renderSurprises = renderSurprises; L.renderAlbum = renderAlbum; L.setView = setView; L.markTab = markTab;
  L.refreshTheme = refreshTheme; L.refreshAdmin = refreshAdmin; L.familyThemeSheet = familyThemeSheet;
  L.renderTyping = renderTyping; L.pushNotif = pushNotif; L.noteNewStatus = noteNewStatus; L.renderNotifBadge = renderNotifBadge; L.renderStatus = renderStatus; L.loadStatus = loadStatus; L.onIncoming = onIncoming; L.markRead = markRead; L.renderGroupBadges = renderGroupBadges; L.msgMenu = msgMenu;
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot);
  else boot();
})();

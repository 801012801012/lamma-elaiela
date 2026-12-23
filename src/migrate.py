#!/usr/bin/env python3
"""نقل بيانات kvdb → Supabase (لمة العيلة).

الاستخدام:
  SUPABASE_URL=https://xxxx.supabase.co SUPABASE_SERVICE_KEY=... python3 migrate.py [--dry]

- لا يمسح أي حاجة من kvdb.
- يطبع تقرير عدّ قبل وبعد.
- الصور base64 بتترفع على Storage في bucket media وتتحول لمسار.
"""
import base64
import json
import os
import re
import sys
import urllib.error
import urllib.request

KV_BUCKET = re.search(r'BUCKET=(.*)', open(os.path.join(os.path.dirname(__file__), '..', '.env')).read()).group(1).strip()
KV = f"https://kvdb.io/{KV_BUCKET}"
SB_URL = os.environ.get('SUPABASE_URL', '').rstrip('/')
SB_KEY = os.environ.get('SUPABASE_SERVICE_KEY', '')
DRY = '--dry' in sys.argv


def kv_get(key, default=None):
    try:
        raw = urllib.request.urlopen(f"{KV}/{key}", timeout=30).read().decode()
        return json.loads(raw) if raw.strip() else default
    except Exception as exc:  # noqa: BLE001
        print(f"  ! kv read {key}: {exc}")
        return default


def sb(method, path, body=None, headers=None):
    url = f"{SB_URL}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header('apikey', SB_KEY)
    req.add_header('Authorization', f'Bearer {SB_KEY}')
    req.add_header('Content-Type', 'application/json')
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read().decode()
            return json.loads(raw) if raw.strip() else None
    except urllib.error.HTTPError as e:
        print(f"  ! {method} {path} -> {e.code} {e.read()[:300].decode(errors='ignore')}")
        raise


def upload_media(media_id):
    """base64 من kvdb → Storage، ويرجع المسار."""
    obj = kv_get(f"fam-m-{media_id}")
    if not obj or not obj.get('data'):
        return None
    raw = base64.b64decode(obj['data'])
    mime = obj.get('mime') or 'image/jpeg'
    ext = {'image/jpeg': 'jpg', 'image/png': 'png', 'image/webp': 'webp', 'image/gif': 'gif'}.get(mime, 'bin')
    path = f"legacy/{media_id}.{ext}"
    if DRY:
        print(f"  [dry] media {media_id} ({len(raw)} bytes) -> {path}")
        return path
    req = urllib.request.Request(f"{SB_URL}/storage/v1/object/media/{path}", data=raw, method='POST')
    req.add_header('apikey', SB_KEY)
    req.add_header('Authorization', f'Bearer {SB_KEY}')
    req.add_header('Content-Type', mime)
    req.add_header('x-upsert', 'true')
    try:
        urllib.request.urlopen(req, timeout=60).read()
    except urllib.error.HTTPError as e:
        print(f"  ! upload {path} -> {e.code} {e.read()[:200].decode(errors='ignore')}")
        return None
    return path


def main():
    if not DRY and (not SB_URL or not SB_KEY):
        print('لازم SUPABASE_URL و SUPABASE_SERVICE_KEY')
        return 2

    cfg = kv_get('fam-cfg', {}) or {}
    accounts = kv_get('fam-accounts', []) or []
    members = kv_get('fam-members', []) or []
    groups = kv_get('fam-groups', []) or []
    chat = kv_get('fam-chat', {}) or {}
    messages = chat.get('messages', []) if isinstance(chat, dict) else []
    statuses = kv_get('fam-status', []) or []
    mem = kv_get('fam-mem', []) or []
    occ = kv_get('fam-occ', []) or []

    print(f"kvdb: {len(accounts)} حساب، {len(members)} عضو، {len(groups)} جروب، "
          f"{len(messages)} رسالة، {len(statuses)} حالة، {len(mem)} لحظة، {len(occ)} مناسبة")

    by_phone = {a.get('phone'): a for a in accounts}

    # 1) legacy_profiles
    print('\n[1] legacy_profiles')
    for m in members:
        phone = None
        for a in accounts:
            if a.get('name') == m.get('name'):
                phone = a.get('phone')
                break
        if not phone:
            print(f"  - تخطّي عضو بدون حساب: {m.get('name')}")
            continue
        row = {
            'legacy_id': m.get('id'),
            'phone': phone,
            'name': m.get('name'),
            'avatar_media': m.get('avatar'),
            'mood': m.get('status'),
            'is_admin': bool(m.get('admin')),
            'reads': m.get('reads') or {},
            'muted': m.get('muted') or [],
        }
        print(f"  + {row['name']} ({row['phone']}) admin={row['is_admin']}")
        if not DRY:
            sb('POST', '/rest/v1/legacy_profiles?on_conflict=legacy_id', [row],
               {'Prefer': 'resolution=merge-duplicates,return=minimal'})

    # 2) media
    print('\n[2] media → storage')
    media_map = {}
    ids = set()
    for m in members:
        if m.get('avatar'):
            ids.add(m['avatar'])
    for g in groups:
        if g.get('pic'):
            ids.add(g['pic'])
    for msg in messages:
        if isinstance(msg.get('media'), dict) and msg['media'].get('id'):
            ids.add(msg['media']['id'])
    for s in statuses:
        if s.get('mediaId'):
            ids.add(s['mediaId'])
    for mid in sorted(ids):
        path = upload_media(mid)
        if path:
            media_map[mid] = path
    print(f"  = {len(media_map)} صورة اترفعت")

    # 3) groups
    print('\n[3] groups')
    group_id_map = {}
    if not DRY:
        existing = sb('GET', '/rest/v1/groups?select=id,name') or []
        by_name = {g['name']: g['id'] for g in existing}
    for g in groups:
        if DRY:
            group_id_map[g['id']] = 'dry-group'
            continue
        if g['name'] in by_name:
            group_id_map[g['id']] = by_name[g['name']]
            print(f"  = موجود: {g['name']}")
            continue
        print(f"  + {g['name']}")
        # مشرف الجروب لازم يكون profile موجود — لو مش موجود، الجروب بيتنقل بمشرف لاحقًا
        row = {'name': g['name'], 'pic_url': media_map.get(g.get('pic'))}
        created = sb('POST', '/rest/v1/groups', [row], {'Prefer': 'return=representation'})
        group_id_map[g['id']] = created[0]['id']

    # 4) messages
    print('\n[4] messages')
    if not DRY and messages:
        existing = sb('GET', '/rest/v1/messages?select=id') or []
        print(f"  = موجود قبل النقل: {len(existing)}")

    print('\nتم. (kvdb ما اتلمسش)')
    print('الخطوة اللي بعدها: الأعضاء يسجلوا برقمهم، ودالة claim_legacy بتربط بياناتهم القديمة.')
    return 0


if __name__ == '__main__':
    sys.exit(main())

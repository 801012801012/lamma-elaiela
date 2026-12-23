#!/bin/bash
# بناء موقع لمة العيلة من src/ إلى site/
set -euo pipefail
SRC="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SRC/.." && pwd)"
cd "$SRC"

fail() { echo "FAIL: $*" >&2; exit 1; }

[ -f .env ] || fail "src/.env مفقود — انسخ src/.env.example إلى src/.env"
set -a; . ./.env; set +a
[ -n "${BUCKET:-}" ] || fail "BUCKET فاضي في src/.env"
[ -n "${TOPIC:-}" ]  || fail "TOPIC فاضي في src/.env"

for f in index.html app.js app2.js styles.css manifest.webmanifest icon.svg; do
  [ -f "$f" ] || fail "src/$f مفقود"
done
[ -d "$ROOT/icons" ] || fail "icons/ مفقود في جذر الريبو"
[ -f "$ROOT/vendor/mqtt.min.js" ] || fail "vendor/mqtt.min.js مفقود في جذر الريبو"

OUT="$ROOT/site"
rm -rf "$OUT" && mkdir -p "$OUT"
cp index.html styles.css manifest.webmanifest icon.svg "$OUT"/
cp -r "$ROOT/icons" "$OUT"/
cp -r "$ROOT/vendor" "$OUT"/
cat app.js app2.js | sed -e "s|__BUCKET__|$BUCKET|g" -e "s|__TOPIC__|$TOPIC|g" > "$OUT/app.js"

grep -q '__BUCKET__\|__TOPIC__' "$OUT/app.js" && fail "placeholders متبقية في app.js"
node --check "$OUT/app.js" || fail "app.js فيه خطأ صياغة"
[ "$(wc -c < "$OUT/app.js")" -gt 50000 ] || fail "app.js صغير بشكل غير طبيعي — الدمج فشل"

echo "OK built $OUT"
echo "  app.js  $(wc -c < "$OUT/app.js") bytes  sha256 $(sha256sum "$OUT/app.js" | cut -c1-16)"
echo "  vendor  $(ls "$OUT/vendor" | tr '\n' ' ')"

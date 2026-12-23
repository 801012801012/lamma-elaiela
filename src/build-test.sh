#!/bin/bash
# بناء نسخة اختبار معزولة (مفاتيح tst-fam-* وتوبك منفصل)
set -euo pipefail
SRC="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SRC/.." && pwd)"
cd "$SRC"
fail() { echo "FAIL: $*" >&2; exit 1; }
for f in index.html app.js app2.js styles.css manifest.webmanifest icon.svg; do
  [ -f "$f" ] || fail "src/$f مفقود"
done
[ -f "$ROOT/vendor/mqtt.min.js" ] || fail "vendor/mqtt.min.js مفقود"
OUT="$ROOT/site-test"
rm -rf "$OUT" && mkdir -p "$OUT"
cp index.html styles.css manifest.webmanifest icon.svg "$OUT"/
cp -r "$ROOT/icons" "$OUT"/
cp -r "$ROOT/vendor" "$OUT"/
cat app.js app2.js | sed -e "s/fam-/tst-fam-/g" \
  -e "s|__BUCKET__|9t5TUX6JHnZd34Cfiyyu2U|g" \
  -e "s|__TOPIC__|lamma-test-topic-01|g" > "$OUT/app.js"
node --check "$OUT/app.js" || fail "app.js فيه خطأ صياغة"
echo "OK built $OUT (test keys)"

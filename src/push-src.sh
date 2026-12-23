#!/bin/bash
# رفع ملفات src/ على الريبو (المصدر) عبر Contents API
set -uo pipefail
SRC="$(cd "$(dirname "$0")" && pwd)"
TOKF="${GITHUB_TOKEN_FILE:-/home/sandbox/.vault/github-token-tab-go-4-ff23c8/password}"
OWNER=801012801012; REPO=lamma-elaiela; API=https://api.github.com
MSG="${1:-src update}"
fail(){ echo "FAIL: $*" >&2; exit 1; }
[ -f "$TOKF" ] || fail "ملف التوكن مش موجود: $TOKF"
TOK=$(cat "$TOKF"); AUTH="Authorization: token $TOK"; ACC="Accept: application/vnd.github+json"
curl -s "$API/user" -H "$AUTH" | jq -r '.login // .message'
put_file(){
  local path="$1" file="$2"
  local sha=$(curl -s "$API/repos/$OWNER/$REPO/contents/$path" -H "$AUTH" | jq -r '.sha // empty')
  base64 -w0 "$file" > /tmp/b64s.txt
  if [ -n "$sha" ]; then
    jq -n --rawfile c /tmp/b64s.txt --arg msg "$MSG $path" --arg br main --arg sha "$sha" '{message:$msg,content:$c,branch:$br,sha:$sha}' > /tmp/bodys.json
  else
    jq -n --rawfile c /tmp/b64s.txt --arg msg "$MSG $path" --arg br main '{message:$msg,content:$c,branch:$br}' > /tmp/bodys.json
  fi
  curl -s -X PUT "$API/repos/$OWNER/$REPO/contents/$path" -H "$AUTH" -H "$ACC" -H "Content-Type: application/json" --data-binary @/tmp/bodys.json | jq -r '.content.path // .message'
}
cd "$SRC"
for f in app.js app2.js index.html styles.css manifest.webmanifest icon.svg build.sh build-test.sh push.sh push-src.sh README.md PLAN.md schema.sql migrate.py .env.example; do
  [ -f "$f" ] && put_file "src/$f" "$SRC/$f"
done

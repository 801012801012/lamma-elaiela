#!/bin/bash
# رفع ملفات site/ على GitHub Pages عبر Contents API (توكن من الـ vault، مش من الكود)
set -uo pipefail
SRC="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SRC/.." && pwd)"
SITE="$ROOT/site"
TOKF="${GITHUB_TOKEN_FILE:-/home/sandbox/.vault/github-token-tab-go-4-ff23c8/password}"
OWNER=801012801012; REPO=lamma-elaiela; API=https://api.github.com
MSG="${1:-update site}"

fail() { echo "FAIL: $*" >&2; exit 1; }
[ -f "$TOKF" ] || fail "ملف التوكن مش موجود: $TOKF (اعمله بـ tools vault write-file --key password --name 'GitHub token TAB.GO 4')"
[ -d "$SITE" ] || fail "site/ مش موجود — شغّل ./build.sh الأول"
TOK=$(cat "$TOKF")
AUTH="Authorization: token $TOK"
ACC="Accept: application/vnd.github+json"

echo "== user =="
curl -s "$API/user" -H "$AUTH" | jq -r '.login // .message'

put_file() {
  local path="$1" file="$2"
  local sha=$(curl -s "$API/repos/$OWNER/$REPO/contents/$path" -H "$AUTH" | jq -r '.sha // empty')
  base64 -w0 "$file" > /tmp/b64.txt
  if [ -n "$sha" ]; then
    jq -n --rawfile c /tmp/b64.txt --arg msg "$MSG $path" --arg br main --arg sha "$sha" '{message:$msg,content:$c,branch:$br,sha:$sha}' > /tmp/body.json
  else
    jq -n --rawfile c /tmp/b64.txt --arg msg "$MSG $path" --arg br main '{message:$msg,content:$c,branch:$br}' > /tmp/body.json
  fi
  curl -s -X PUT "$API/repos/$OWNER/$REPO/contents/$path" -H "$AUTH" -H "$ACC" -H "Content-Type: application/json" --data-binary @/tmp/body.json | jq -r '.content.path // .message'
}

cd "$SITE"
find . -type f | sed 's|^\./||' | sort | while read -r f; do put_file "$f" "$SITE/$f"; done

echo "== pages =="
curl -s "$API/repos/$OWNER/$REPO/pages" -H "$AUTH" -H "$ACC" | jq -r '.html_url // .message'

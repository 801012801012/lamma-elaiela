#!/bin/bash
set -u
TOK=$(cat /home/sandbox/.vault/github-token-tab-go-4-ff23c8/password)
OWNER=801012801012; REPO=lamma-elaiela; API=https://api.github.com
AUTH="Authorization: token $TOK"
ACC="Accept: application/vnd.github+json"
echo "== user =="; curl -s $API/user -H "$AUTH" | jq -r '.login // .message'
put_file() {
  local path="$1" file="$2"
  local sha=$(curl -s "$API/repos/$OWNER/$REPO/contents/$path" -H "$AUTH" | jq -r '.sha // empty')
  base64 -w0 "$file" > /tmp/b64.txt
  if [ -n "$sha" ]; then
    jq -n --rawfile c /tmp/b64.txt --arg msg "update $path" --arg br main --arg sha "$sha" '{message:$msg,content:$c,branch:$br,sha:$sha}' > /tmp/body.json
  else
    jq -n --rawfile c /tmp/b64.txt --arg msg "add $path" --arg br main '{message:$msg,content:$c,branch:$br}' > /tmp/body.json
  fi
  curl -s -X PUT "$API/repos/$OWNER/$REPO/contents/$path" -H "$AUTH" -H "$ACC" -H "Content-Type: application/json" --data-binary @/tmp/body.json | jq -r '.content.path // .message'
}
put_file index.html /workspace/lamma/site/index.html
for f in styles.css app.js manifest.webmanifest icon.svg; do put_file "$f" "/workspace/lamma/site/$f"; done
for f in icons/icon-192.png icons/icon-512.png icons/icon-180.png icons/apple-touch-icon.png icons/icon-96.png icons/favicon-32.png; do put_file "$f" "/workspace/lamma/site/$f"; done
echo "== pages =="
curl -s -X POST "$API/repos/$OWNER/$REPO/pages" -H "$AUTH" -H "$ACC" -H "Content-Type: application/json" -d '{"source":{"branch":"main","path":"/"}}' | jq -r '.html_url // .message'

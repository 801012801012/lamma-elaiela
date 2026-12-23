#!/bin/bash
set -eu
cd /workspace/lamma
source .env
rm -rf site && mkdir -p site
cp index.html styles.css manifest.webmanifest icon.svg site/
cp -r icons site/
cp -r vendor site/
cat app.js app2.js | sed -e "s/__BUCKET__/$BUCKET/g" -e "s/__TOPIC__/$TOPIC/g" > site/app.js
node --check site/app.js 2>&1 || true
ls -la site

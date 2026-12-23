#!/bin/bash
set -eu
cd /workspace/lamma
rm -rf site-test && mkdir -p site-test
cp index.html styles.css manifest.webmanifest icon.svg site-test/
cp -r vendor site-test/ 2>/dev/null || true
cp -r icons site-test/
cat app.js app2.js | sed -e "s/fam-/tst-fam-/g" \
  -e "s/__BUCKET__/9t5TUX6JHnZd34Cfiyyu2U/g" \
  -e "s/__TOPIC__/lamma-test-topic-01/g" > site-test/app.js
node --check site-test/app.js
echo "test build ok"

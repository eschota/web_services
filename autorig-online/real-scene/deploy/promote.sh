#!/usr/bin/env bash
set -euo pipefail
base=/srv/autorig/scene
rel="$1"
[[ "$rel" =~ ^[0-9]+$ ]] || exit 2
release="$base/releases/$rel"
exec 9>"$base/promote.lock"
flock 9
if ! id real-scene >/dev/null 2>&1; then
  useradd --system --home-dir "$base/data" --no-create-home --shell /usr/sbin/nologin real-scene
fi
install -d -m 750 -o real-scene -g real-scene "$base/data" "$base/data/tmp"
install -d "$release"
previous=$(readlink -f "$base/current" || true)
tar xf "$base/stage/$rel.tar" -C "$release"
if [[ -d "$previous/dist" ]]; then
  cp -an "$previous/dist/." "$release/dist/"
fi
ln -s "$base/data" "$release/.work"
if [[ -d "$previous/node_modules" ]] && cmp -s "$previous/package-lock.json" "$release/package-lock.json"; then
  cp -al "$previous/node_modules" "$release/node_modules"
else
  (cd "$release" && npm ci --ignore-scripts --omit=dev --no-audit --no-fund --cache "$base/npm-cache")
fi
install -m 644 "$release/deploy/real-scene.service" /etc/systemd/system/real-scene.service
install -m 644 "$release/deploy/scene.conf" /etc/nginx/snippets/autorig-real-scene.conf
conf=/etc/nginx/sites-enabled/autorig.online-storage
if ! grep -q 'include /etc/nginx/snippets/autorig-real-scene.conf;' "$conf"; then
  cp -a "$conf" "$base/nginx.before-scene"
  python3 - "$conf" <<'PY'
from pathlib import Path
import sys
p=Path(sys.argv[1])
v=p.read_text()
anchor='    include /etc/nginx/snippets/autorig-real-volumetric-webgl.conf;'
assert v.count(anchor)==1
t=p.with_name('.scene-migration')
t.write_text(v.replace(anchor,anchor+'\n    include /etc/nginx/snippets/autorig-real-scene.conf;'))
t.chmod(p.stat().st_mode)
t.replace(p)
PY
fi
nginx -t
ln -s "$release" "$base/.next-$rel"
mv -Tf "$base/.next-$rel" "$base/current"
systemctl daemon-reload
systemctl enable real-scene.service >/dev/null
systemctl restart real-scene.service
for i in {1..25}; do
  if curl -fsS http://127.0.0.1:8287/api/version 2>/dev/null | grep -q "$rel"; then
    systemctl reload nginx
    echo "Serving Real Scene $rel. Previous $previous"
    exit 0
  fi
  sleep .4
done
if [[ -d "$previous/dist" ]]; then
  ln -s "$previous" "$base/.restore-$rel"
  mv -Tf "$base/.restore-$rel" "$base/current"
  systemctl restart real-scene.service
fi
journalctl -u real-scene.service -n 14 --no-pager
exit 1

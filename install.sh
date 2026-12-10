#!/usr/bin/env bash
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
  echo "Run: sudo bash install.sh" >&2
  exit 1
fi
source_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
target=/opt/astrbot-cloud-relay
config=/etc/astrbot-cloud-relay
user=astrbot-cloud-relay
if ! id "$user" >/dev/null 2>&1; then
  useradd --system --user-group --home-dir /var/lib/astrbot-cloud-relay --shell /usr/sbin/nologin "$user"
fi
install -d -m 755 "$target"
install -d -m 750 -o root -g "$user" "$config"
if [[ ! -e "$config/clients.json" ]]; then
  install -m 640 -o root -g "$user" /dev/null "$config/clients.json"
  printf '{}\n' > "$config/clients.json"
fi
if [[ "$source_dir" != "$target" ]]; then
  install -m 644 "$source_dir/server.py" "$source_dir/requirements.txt" "$target/"
fi
if [[ ! -x "$target/.venv/bin/python" ]]; then
  python3 -m venv "$target/.venv"
fi
"$target/.venv/bin/python" -m pip install -r "$target/requirements.txt"
install -m 644 "$source_dir/astrbot-cloud-relay.service" /etc/systemd/system/
systemctl daemon-reload
systemctl enable astrbot-cloud-relay
systemctl restart astrbot-cloud-relay
for attempt in {1..15}; do
  if curl -fsS http://127.0.0.1:8788/health; then
    echo
    exit 0
  fi
  sleep 1
done
systemctl status astrbot-cloud-relay --no-pager >&2
exit 1

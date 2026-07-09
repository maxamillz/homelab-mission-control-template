# Homelab Mission Control Template

A small Flask/Gunicorn dashboard template for homelabs: service cards, health checks, host telemetry, optional Redis activity events, and an embeddable architecture tab.

## Quick start

```bash
git clone https://github.com/maxamillz/homelab-mission-control-template.git
cd homelab-mission-control-template
cp .env.example .env
python3 - <<'PY'
from pathlib import Path
import secrets
p = Path('.env')
s = p.read_text().replace('DASHBOARD_ADMIN_TOKEN=change-me-before-use', 'DASHBOARD_ADMIN_TOKEN=' + secrets.token_hex(32))
p.write_text(s)
PY
cp data/dashboard-items.example.json data/dashboard-items.json
cp data/discovered-sites.example.json data/discovered-sites.json
# Start the Docker Compose stack after reviewing .env and data/*.json.
```

Then open `http://YOUR-HOST:8126/`.

## Add your services

Edit `data/dashboard-items.json`:

```json
{
  "items": [
    {
      "id": "router",
      "name": "Router",
      "group": "Network",
      "kind": "http",
      "host": "192.168.1.1",
      "port": 80,
      "url": "http://192.168.1.1/",
      "notes": "Gateway admin page",
      "order": 10
    }
  ]
}
```

Restart the service after large data edits, or wait for the dashboard refresh interval.

## Security defaults

- Read-only routes (`/`, `/health`, `/api/status`, `/metrics`) are public.
- Mutating routes require `DASHBOARD_ADMIN_TOKEN` when `DASHBOARD_REQUIRE_AUTH=true`.
- Restart/fix webhooks and command execution are disabled unless `CONTROL_ACTIONS_ENABLED=true`.
- Active LAN scanning is disabled unless `SCAN_ENABLED=true`.
- Container uses `read_only`, `no-new-privileges`, and drops all Linux capabilities.

Example admin API call:

```bash
TOKEN=$(grep '^DASHBOARD_ADMIN_TOKEN=' .env | cut -d= -f2-)
curl -fsS -X POST http://127.0.0.1:8126/api/items \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"Example","url":"http://example.local/","kind":"http"}'
```

## Environment

Copy `.env.example` to `.env` and customize:

| Variable | Default | Purpose |
|---|---:|---|
| `DASHBOARD_PORT` | `8126` | Host port exposed by Docker Compose |
| `DASHBOARD_REQUIRE_AUTH` | `true` | Require token for mutating APIs |
| `DASHBOARD_ADMIN_TOKEN` | change me | Bearer token for writes/control APIs |
| `CONTROL_ACTIONS_ENABLED` | `false` | Enable restart/fix actions |
| `SCAN_ENABLED` | `false` | Enable `/api/scan` active network scan |
| `REFRESH_SECONDS` | `30` | Dashboard refresh interval |
| `CHECK_TIMEOUT` | `2.0` | HTTP/socket health timeout |

## Development checks

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r app/requirements.txt pytest
python -m py_compile app/app.py
pytest -q
```

## Template notes

This repo intentionally ships generic sample monitors only. Put your real hostnames, IPs, tokens, and cookies in `.env` or `data/dashboard-items.json`, which are ignored by git.

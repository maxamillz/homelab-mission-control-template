import json, os, re, shlex, socket, ssl, subprocess, time, threading, uuid
from functools import wraps
from hmac import compare_digest
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from flask import Flask, jsonify, request, Response, stream_with_context

# Redis imports
import redis

# ─── Unified Config ────────────────────────────────────────────────
import sys
CONFIG_PATH = Path(os.environ.get("HERMES_CONFIG", "~/config/hermes.yaml")).expanduser()
config = {}
def get(key, default=None): return default
if CONFIG_PATH.exists():
    try:
        sys.path.insert(0, str(CONFIG_PATH.parent))
        from hermes_config import config, get
    except Exception as e:
        print(f"Config load skipped: {e}")

DASHBOARD_DATA_DIR = Path(os.environ.get("DASHBOARD_DATA_DIR", get("services.homelab_dashboard.data_dir", "~/.hermes/state/homelab-dashboard"))).expanduser()
DATA_FILE = Path(os.environ.get("DASHBOARD_DATA_FILE", str(DASHBOARD_DATA_DIR / "dashboard-items.json"))).expanduser()
DISCOVERY_FILE = Path(os.environ.get("DISCOVERY_FILE", str(DASHBOARD_DATA_DIR / "discovered-sites.json"))).expanduser()
CHECK_TIMEOUT = float(os.environ.get("CHECK_TIMEOUT", str(get("monitoring.check_timeout_seconds", 2.0))))
SCAN_TIMEOUT = float(os.environ.get("SCAN_TIMEOUT", str(get("monitoring.scan_timeout_seconds", 0.7))))
REFRESH_SECONDS = int(os.environ.get("REFRESH_SECONDS", str(get("monitoring.check_interval_seconds", 30))))
# Ports for the two Hermes static sites, embedded as tabs in the dashboard.
# They're served on their own nginx containers (see hermes-sites/docker-compose.yml)
# and reached at <same host the dashboard is viewed from>:<port>, so no IP is baked in.
ARCHITECTURE_PORT = os.environ.get("ARCHITECTURE_PORT", "8126")
PROJECTS_PORT = os.environ.get("PROJECTS_PORT", "8127")
LAN_CIDR_PREFIX = os.environ.get("LAN_CIDR_PREFIX", get("network.lan_cidr", "192.168.1"))
RESTART_TIMEOUT = int(os.environ.get("RESTART_TIMEOUT", str(get("monitoring.restart_timeout_seconds", 45))))

def load_restart_commands():
    raw = os.environ.get("RESTART_COMMANDS", "{}").strip() or "{}"
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}

RESTART_COMMANDS = load_restart_commands()

DEFAULT_ITEMS = [
    {
        "id": "dashboard-self",
        "name": "Mission Control",
        "group": "Mission Control",
        "kind": "http",
        "host": "localhost",
        "port": 8080,
        "url": "http://localhost:8080/health",
        "notes": "This dashboard health endpoint",
        "order": 0
    },
    {
        "id": "example-service",
        "name": "Example Service",
        "group": "Examples",
        "kind": "http",
        "host": "example.local",
        "port": 80,
        "url": "http://example.local/",
        "notes": "Replace this with your own service",
        "order": 10
    }
]
SCAN_PORTS=[80,443,4000,4001,5000,5001,7676,8123,8124,8337,8095,8080,8081,9000,9443,32400,8989,7878,6767,5055,9696,8181,8686,8787,8096,8920]
HTTPS_PORTS={443,4001,5001,9443,8920}
SERVICE_HINTS=[("Home Assistant",["home assistant"]),("RomM",["romm"]),("Yamtrack",["yamtrack"]),("Plex",["plex"]),("Sonarr",["sonarr"]),("Radarr",["radarr"]),("Bazarr",["bazarr"]),("Portainer",["portainer"]),("Synology",["synology","diskstation"]),("SABnzbd",["sabnzbd"]),("Jellyfin",["jellyfin"]),("Dashboard",["dashboard"])]

# ─── Redis Telemetry Layer ───────────────────────────────────────────
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
REDIS_DB = int(os.environ.get("REDIS_DB", "0"))
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD") or None
REDIS_RETRY_SECONDS = int(os.environ.get("REDIS_RETRY_SECONDS", "30"))
STATUS_CACHE_SECONDS = int(os.environ.get("STATUS_CACHE_SECONDS", "10"))

HOSTS = [
{
    "id": "local",
    "name": "Local Host",
    "host": os.environ.get("LOCAL_HOST", "127.0.0.1"),
    "telemetry_url": os.environ.get("LOCAL_TELEMETRY_URL", ""),
    "local": True,
},
{
    "id": "node-a",
    "name": "Node A",
    "host": os.environ.get("NODE_A_HOST", "192.168.1.10"),
    "telemetry_url": os.environ.get("NODE_A_TELEMETRY_URL", ""),
    "local": False,
},
{
    "id": "node-b",
    "name": "Node B",
    "host": os.environ.get("NODE_B_HOST", "192.168.1.11"),
    "telemetry_url": os.environ.get("NODE_B_TELEMETRY_URL", ""),
    "local": False,
},
]

# Media and climate integrations for the new Mission Control panel.
RADARR_API_URL = (os.environ.get("RADARR_API_URL") or os.environ.get("RADARR_URL") or "").strip().rstrip("/")
RADARR_API_KEY = (os.environ.get("RADARR_API_KEY") or os.environ.get("RADARR_TOKEN") or "").strip()
SONARR_API_URL = (os.environ.get("SONARR_API_URL") or os.environ.get("SONARR_URL") or "").strip().rstrip("/")
SONARR_API_KEY = (os.environ.get("SONARR_API_KEY") or os.environ.get("SONARR_TOKEN") or "").strip()
CLIMATE_URL = (os.environ.get("CLIMATE_URL") or os.environ.get("ECOBEE_URL") or "").strip()
CLIMATE_API_KEY = (os.environ.get("CLIMATE_API_KEY") or os.environ.get("ECOBEE_API_KEY") or "").strip()
CLIMATE_AUTH_MODE = (os.environ.get("CLIMATE_AUTH_MODE") or "x-api-key").strip().lower()
CLIMATE_DEFAULT_COOKIE_FILE = str((DASHBOARD_DATA_DIR / "ecobee-cookies.json").expanduser())
CLIMATE_COOKIE_FILE = (os.environ.get("CLIMATE_COOKIE_FILE") or os.environ.get("ECOBEE_COOKIE_FILE") or CLIMATE_DEFAULT_COOKIE_FILE).strip()
CLIMATE_COOKIE_HEADER = (os.environ.get("CLIMATE_COOKIE_HEADER") or os.environ.get("ECOBEE_COOKIE_HEADER") or "").strip()
CLIMATE_COOKIE_JSON = (os.environ.get("CLIMATE_COOKIE_JSON") or "").strip()
_redis_client = None
_redis_lock = threading.Lock()
_last_redis_failure_ts = 0
_status_cache = {"ts": 0, "data": None}
_status_cache_lock = threading.Lock()
_last_service_states = {}

def get_redis():
    """Get or create Redis client with short failure backoff."""
    global _redis_client, _last_redis_failure_ts
    if _redis_client is None and time.time() - _last_redis_failure_ts < REDIS_RETRY_SECONDS:
        return None
    with _redis_lock:
        if _redis_client is None:
            try:
                _redis_client = redis.Redis(
                    host=REDIS_HOST,
                    port=REDIS_PORT,
                    db=REDIS_DB,
                    password=REDIS_PASSWORD,
                    decode_responses=True,
                    socket_connect_timeout=2,
                    socket_timeout=2,
                    retry_on_timeout=True,
                )
                _redis_client.ping()
            except Exception as e:
                _redis_client = None
                _last_redis_failure_ts = time.time()
                print(f"Redis connection failed: {e}")
        return _redis_client

# Redis channels for telemetry
TELEMETRY_CHANNELS = {
    "services": "telemetry:services",
    "agents": "telemetry:agents",
    "scripts": "telemetry:scripts",
    "system": "telemetry:system",
    "health": "telemetry:health",
    "fix": "telemetry:fix",
    "scan": "telemetry:scan",
    "agent": "telemetry:agent",
    "custom": "telemetry:custom",
}
TELEMETRY_STREAM = "telemetry:events"
STREAM_MAX_LEN = 1000

# Background listener for Pub/Sub
_telemetry_listener_thread = None
_telemetry_listener_stop = threading.Event()

def publish_telemetry(channel_key: str, event: dict):
    """Publish event to Redis channel and persist to stream."""
    r = get_redis()
    if not r:
        return False
    channel = TELEMETRY_CHANNELS.get(channel_key)
    if not channel:
        return False
    event.setdefault("timestamp", datetime.now().isoformat())
    event.setdefault("id", str(uuid.uuid4())[:8])
    try:
        r.publish(channel, json.dumps(event))
        r.xadd(TELEMETRY_STREAM, {"channel": channel_key, "event": json.dumps(event)}, maxlen=STREAM_MAX_LEN)
        return True
    except Exception as e:
        print(f"Redis publish error: {e}")
        return False

def subscribe_telemetry(channels: list = None, handler=None):
    """Subscribe to telemetry channels and call handler for each message."""
    r = get_redis()
    if not r:
        return
    pubsub = r.pubsub()
    target_channels = [TELEMETRY_CHANNELS[c] for c in (channels or TELEMETRY_CHANNELS.keys())]
    pubsub.subscribe(*target_channels)
    for message in pubsub.listen():
        if _telemetry_listener_stop.is_set():
            break
        if message["type"] == "message" and handler:
            try:
                data = json.loads(message["data"])
                data["_channel"] = message["channel"]
                handler(data)
            except Exception as e:
                print(f"Telemetry handler error: {e}")

def start_telemetry_listener(handler):
    """Start background thread listening for telemetry events."""
    global _telemetry_listener_thread, _telemetry_listener_stop
    _telemetry_listener_stop.clear()
    _telemetry_listener_thread = threading.Thread(
        target=subscribe_telemetry,
        args=(None, handler),
        daemon=True,
    )
    _telemetry_listener_thread.start()
    return _telemetry_listener_thread

def stop_telemetry_listener():
    """Stop the background telemetry listener."""
    global _telemetry_listener_thread
    _telemetry_listener_stop.set()
    if _telemetry_listener_thread:
        _telemetry_listener_thread.join(timeout=2)
        _telemetry_listener_thread = None

app = Flask(__name__)


def env_bool(name, default="false"):
    return str(os.environ.get(name, default)).strip().lower() in {"1", "true", "yes", "on"}

DASHBOARD_ADMIN_TOKEN = (os.environ.get("DASHBOARD_ADMIN_TOKEN") or "").strip()
DASHBOARD_REQUIRE_AUTH = env_bool("DASHBOARD_REQUIRE_AUTH", "false")
CONTROL_ACTIONS_ENABLED = env_bool("CONTROL_ACTIONS_ENABLED", "false")
SCAN_ENABLED = env_bool("SCAN_ENABLED", "false")

def admin_token_from_request():
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth.split(" ", 1)[1].strip()
    return (request.headers.get("X-Dashboard-Token") or "").strip()

def require_admin_response():
    if not DASHBOARD_REQUIRE_AUTH and not DASHBOARD_ADMIN_TOKEN:
        return None
    if not DASHBOARD_ADMIN_TOKEN:
        return jsonify({"status":"error","error":"admin token not configured"}), 503
    supplied = admin_token_from_request()
    if supplied and compare_digest(supplied, DASHBOARD_ADMIN_TOKEN):
        return None
    return jsonify({"status":"error","error":"admin token required"}), 401

def require_admin(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        auth_error = require_admin_response()
        if auth_error:
            return auth_error
        return fn(*args, **kwargs)
    return wrapper

@app.after_request
def add_security_headers(resp):
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    resp.headers.setdefault("Referrer-Policy", "no-referrer")
    resp.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
    return resp

def now(): return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def ensure_files():
    DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    DISCOVERY_FILE.parent.mkdir(parents=True, exist_ok=True)
    if not DATA_FILE.exists(): save_items(DEFAULT_ITEMS)
    if not DISCOVERY_FILE.exists(): save_discovery_payload({"updated":None,"sites":[],"hidden_urls":[]})

def load_items():
    ensure_files()
    try:
        d=json.loads(DATA_FILE.read_text())
        return d.get("items", d if isinstance(d,list) else [])
    except Exception:
        return DEFAULT_ITEMS[:]

def save_items(items):
    DATA_FILE.parent.mkdir(parents=True,exist_ok=True)
    DATA_FILE.write_text(json.dumps({"updated":now(),"items":items},indent=2,sort_keys=True))

def item_sort_key(item):
    try: order_val = int(item.get("order"))
    except Exception: order_val = 10000
    return (order_val, item.get("group", ""), item.get("host", ""), item.get("name", ""))

def load_discovery_payload():
    ensure_files()
    try:
        d=json.loads(DISCOVERY_FILE.read_text())
        if isinstance(d, list):
            return {"updated":None,"sites":d,"hidden_urls":[]}
        if isinstance(d, dict):
            d.setdefault("sites", [])
            d.setdefault("hidden_urls", [])
            return d
    except Exception:
        pass
    return {"updated":None,"sites":[],"hidden_urls":[]}

def save_discovery_payload(payload):
    DISCOVERY_FILE.parent.mkdir(parents=True,exist_ok=True)
    payload.setdefault("sites", [])
    payload.setdefault("hidden_urls", [])
    DISCOVERY_FILE.write_text(json.dumps(payload,indent=2,sort_keys=True))

def load_discovered(include_hidden=False):
    d=load_discovery_payload()
    hidden=set(d.get("hidden_urls",[]))
    sites=d.get("sites",[])
    return sites if include_hidden else [s for s in sites if s.get("url") not in hidden]

def normalize_id(t):
    return (re.sub(r"[^a-z0-9]+","-",(t or "item").lower()).strip("-") or "item")+f"-{int(time.time()*1000)}"



def find_item(item_id):
    for item in load_items():
        if item.get("id") == item_id:
            return item
    return None

def send_wol(mac, broadcast=None):
    clean=re.sub(r"[^0-9a-fA-F]", "", mac or "")
    if len(clean) != 12:
        return False, "missing/invalid MAC address"
    packet=bytes.fromhex("ff"*6 + clean*16)
    targets=[]
    if broadcast:
        targets.append(broadcast)
    targets.append("255.255.255.255")
    last_err=""
    for target in dict.fromkeys(targets):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
                sock.settimeout(1)
                sock.sendto(packet, (target, 9))
            return True, f"sent Wake-on-LAN packet to {target}"
        except Exception as e:
            last_err=str(e)[:90]
    return False, last_err or "Wake-on-LAN send failed"

def call_fix_url(url):
    try:
        ctx=ssl._create_unverified_context()
        req=Request(url, data=b"{}", headers={"User-Agent":"HomelabDashboardFix/2.2","Content-Type":"application/json"}, method="POST")
        with urlopen(req, timeout=5, context=ctx) as r:
            return True, f"fix URL returned HTTP {r.status}"
    except HTTPError as e:
        return e.code < 500, f"fix URL returned HTTP {e.code}"
    except Exception as e:
        return False, str(e)[:120]

def call_restart_url(url):
    try:
        ctx=ssl._create_unverified_context()
        req=Request(url, data=b"{}", headers={"User-Agent":"HomelabDashboardRestart/2.3","Content-Type":"application/json"}, method="POST")
        with urlopen(req, timeout=RESTART_TIMEOUT, context=ctx) as r:
            return True, f"restart webhook returned HTTP {r.status}"
    except HTTPError as e:
        return e.code < 500, f"restart webhook returned HTTP {e.code}"
    except Exception as e:
        return False, str(e)[:160]

def restart_command_for(item):
    key=(item.get("restart_key") or item.get("restart_cmd") or "").strip()
    if not key:
        return "", None
    cmd=RESTART_COMMANDS.get(key)
    if isinstance(cmd, str):
        cmd=shlex.split(cmd)
    if not isinstance(cmd, list) or not cmd or not all(isinstance(x, str) for x in cmd):
        return key, None
    return key, cmd

def item_restartable(item):
    if (item.get("restart_url") or item.get("fix_url") or "").strip():
        return True
    _,cmd=restart_command_for(item)
    return bool(cmd)

def restart_item(item):
    if not CONTROL_ACTIONS_ENABLED:
        return {"status":"error","attempted":False,"message":"Control actions are disabled. Set CONTROL_ACTIONS_ENABLED=true to allow restart/fix webhooks or commands."}
    before=check_item(item)
    actions=[]
    restart_url=(item.get("restart_url") or item.get("fix_url") or "").strip()
    if restart_url:
        ok,detail=call_restart_url(restart_url)
        actions.append({"type":"restart_url","ok":ok,"detail":detail})
    else:
        key,cmd=restart_command_for(item)
        if cmd:
            try:
                p=subprocess.run(cmd, text=True, capture_output=True, timeout=RESTART_TIMEOUT)
                output=((p.stdout or "")+"\n"+(p.stderr or "")).strip()[-500:]
                detail=f"command '{key}' exited {p.returncode}" + (f": {output}" if output else "")
                actions.append({"type":"restart_command","ok":p.returncode==0,"detail":detail})
            except Exception as e:
                actions.append({"type":"restart_command","ok":False,"detail":str(e)[:200]})
        else:
            actions.append({"type":"restart","ok":False,"detail":"No restart action configured. Add restart_url/fix_url to the item or set restart_key with a matching RESTART_COMMANDS entry."})
    time.sleep(2)
    after=check_item(item)
    attempted=any(a.get("ok") for a in actions)
    result = {"status":"ok","attempted":attempted,"message":"Restart action finished." if attempted else "No restart action ran.","before":before,"after":after,"actions":actions}
    
    # Publish telemetry event for restart action
    publish_telemetry("services", {
        "type": "service_restart",
        "service_id": item.get("id"),
        "service_name": item.get("name"),
        "service_group": item.get("group"),
        "attempted": attempted,
        "actions": actions,
        "before_status": before.get("online"),
        "after_status": after.get("online"),
    })
    
    return result

def fix_item(item):
    if not CONTROL_ACTIONS_ENABLED:
        return {"status":"error","attempted":False,"fixed":False,"message":"Control actions are disabled. Set CONTROL_ACTIONS_ENABLED=true to allow restart/fix webhooks or commands."}
    before=check_item(item)
    actions=[]
    attempted=False
    if before.get("ok"):
        return {"status":"ok","attempted":False,"fixed":True,"message":"Already online; no fix needed.","before":before,"after":before,"actions":actions}
    fix_url=(item.get("fix_url") or item.get("restart_url") or "").strip()
    if fix_url:
        attempted=True
        ok,detail=call_fix_url(fix_url)
        actions.append({"type":"fix_url","ok":ok,"detail":detail})
    elif item.get("mac"):
        attempted=True
        ok,detail=send_wol(item.get("mac"), item.get("broadcast"))
        actions.append({"type":"wake_on_lan","ok":ok,"detail":detail})
        time.sleep(2)
    else:
        actions.append({"type":"diagnostic","ok":False,"detail":"No automatic fix configured. Add a mac field for Wake-on-LAN or fix_url/restart_url for a restart webhook."})
    after=check_item(item)
    fixed=bool(after.get("ok"))
    if fixed:
        msg="Fix check passed; item is online now."
    elif attempted:
        msg="Fix attempted, but the item is still down."
    else:
        msg="No safe automatic fix is configured for this item."
    result = {"status":"ok","attempted":attempted,"fixed":fixed,"message":msg,"before":before,"after":after,"actions":actions}
    
    # Publish telemetry event for fix action
    publish_telemetry("services", {
        "type": "service_fix",
        "service_id": item.get("id"),
        "service_name": item.get("name"),
        "service_group": item.get("group"),
        "attempted": attempted,
        "fixed": fixed,
        "actions": actions,
        "before_status": before.get("online"),
        "after_status": after.get("online"),
    })
    
    return result

def tcp_open(host,port,timeout=CHECK_TIMEOUT):
    st=time.time()
    try:
        with socket.create_connection((host,int(port)),timeout=timeout):
            return True,"open",int((time.time()-st)*1000)
    except Exception as e:
        return False,str(e)[:90],int((time.time()-st)*1000)

def http_probe(url,timeout=CHECK_TIMEOUT):
    st=time.time(); ctx=ssl._create_unverified_context()
    try:
        with urlopen(Request(url,headers={"User-Agent":"HomelabDashboard/2.1"}),timeout=timeout,context=ctx) as r:
            return 200<=r.status<500,f"HTTP {r.status}",int((time.time()-st)*1000)
    except HTTPError as e:
        return e.code<500,f"HTTP {e.code}",int((time.time()-st)*1000)
    except Exception as e:
        return False,str(e)[:90],int((time.time()-st)*1000)

def check_item(item):
    url=item.get("url") or ""; host=item.get("host") or ""; port=item.get("port")
    if url.startswith(("http://","https://")):
        ok,detail,lat=http_probe(url)
    elif host and port:
        ok,detail,lat=tcp_open(host,port)
    elif host:
        ok=False; detail="no common ports open"; lat=0
        for p in [22,80,443,3389,5000,8080,8081,32400]:
            ok,detail,lat=tcp_open(host,p,0.35)
            if ok:
                detail=f"PC reachable on {p}"
                break
    else:
        ok,detail,lat=False,"missing host/url",0
    out=dict(item)
    out.update({"online":ok,"ok":ok,"detail":detail,"latency_ms":lat,"source":"manual","restartable":item_restartable(item)})
    return out


def build_status_payload(force=False, publish_changes=True):
    now_ts = time.time()
    with _status_cache_lock:
        if not force and _status_cache["data"] and now_ts - _status_cache["ts"] < STATUS_CACHE_SECONDS:
            return _status_cache["data"]

    items = sorted(load_items(), key=item_sort_key)
    max_workers = min(32, max(4, len(items)))
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        services = list(ex.map(check_item, items))

    if publish_changes:
        for svc in services:
            key = svc.get("id")
            state = {"online": svc.get("online"), "detail": svc.get("detail")}
            if _last_service_states.get(key) != state:
                _last_service_states[key] = state
                publish_telemetry("services", {
                    "type": "service_status_changed",
                    "service_id": svc.get("id"),
                    "service_name": svc.get("name"),
                    "service_group": svc.get("group"),
                    "online": svc.get("online"),
                    "detail": svc.get("detail"),
                    "latency_ms": svc.get("latency_ms"),
                })

    for site in load_discovered():
        services.append({
            "id": "disc-" + re.sub(r"[^a-z0-9]+", "-", site.get("url", "").lower()).strip("-"),
            "name": "[SCAN] " + site.get("name", site.get("url", "Unknown")),
            "group": "Scanned / Not Added Yet",
            "kind": "discovered",
            "url": site.get("url"),
            "host": site.get("host"),
            "port": site.get("port"),
            "online": bool(site.get("online")),
            "ok": bool(site.get("online")),
            "detail": "last seen " + site.get("last_seen", "unknown"),
            "latency_ms": None,
            "source": "scan",
        })

    payload = {
        "generated_at": now(),
        "refresh_seconds": REFRESH_SECONDS,
        "count": len(services),
        "ok_count": sum(1 for s in services if s.get("ok")),
        "services": services,
    }
    with _status_cache_lock:
        _status_cache["ts"] = now_ts
        _status_cache["data"] = payload
    return payload


def local_resource_metrics():
    try:
        import psutil

        cpu = psutil.cpu_percent(interval=0.05)
        mem = psutil.virtual_memory()
        disk = psutil.disk_usage('/')

        return {
            'cpu_percent': round(float(cpu), 1),
            'ram_percent': round(float(mem.percent), 1),
            'disk_percent': round(float(disk.percent), 1),
            'ram_total_gb': round(mem.total / (1024 ** 3), 1),
            'disk_total_gb': round(disk.total / (1024 ** 3), 1),
            'gpu_percent': None,
            'gpu_name': None,
            'gpu_vram_total_gb': None,
            'source': 'local_psutil',
        }
    except Exception as e:
        try:
            import shutil
            import time

            def read_cpu_stats(path='/proc/stat'):
                with open(path, 'r', encoding='utf-8', errors='ignore') as f:
                    parts = f.readline().split()
                if not parts or parts[0] != 'cpu':
                    return None, None
                values = [float(p) for p in parts[1:]]
                total = sum(values)
                idle = values[3] + values[4]
                return total, idle

            t0, i0 = read_cpu_stats()
            time.sleep(0.05)
            t1, i1 = read_cpu_stats()

            cpu_percent = 0.0
            if t0 is not None and t1 is not None and t1 > t0:
                delta_total = t1 - t0
                delta_idle = i1 - i0
                cpu_percent = round(max(0.0, 100.0 - (delta_idle / delta_total) * 100.0), 1)

            mem_total = 0
            mem_avail = 0
            with open('/proc/meminfo', 'r', encoding='utf-8', errors='ignore') as f:
                for line in f:
                    if line.startswith('MemTotal:'):
                        mem_total = int(line.split()[1]) * 1024
                    elif line.startswith('MemAvailable:'):
                        mem_avail = int(line.split()[1]) * 1024

            ram_percent = None
            if mem_total > 0 and mem_avail > 0:
                ram_percent = round(((mem_total - mem_avail) / mem_total) * 100.0, 1)

            disk = shutil.disk_usage('/')
            disk_percent = round((disk.used / disk.total) * 100.0, 1) if disk.total else None

            return {
                'cpu_percent': cpu_percent if isinstance(cpu_percent, (int, float)) else None,
                'ram_percent': ram_percent,
                'disk_percent': disk_percent,
                'ram_total_gb': round(mem_total / (1024 ** 3), 1) if mem_total else None,
                'disk_total_gb': round(disk.total / (1024 ** 3), 1) if disk.total else None,
                'gpu_percent': None,
                'gpu_name': None,
                'gpu_vram_total_gb': None,
                'source': 'local_fallback',
                'error': str(e)[:120],
            }
        except Exception as fallback_error:
            return {
                'cpu_percent': None,
                'ram_percent': None,
                'disk_percent': None,
                'ram_total_gb': None,
                'disk_total_gb': None,
                'gpu_percent': None,
                'gpu_name': None,
                'gpu_vram_total_gb': None,
                'source': 'local_error',
                'error': str(fallback_error)[:120],
            }

def _prom_values(text):
    vals = {}
    names = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        m = re.match(r'([a-zA-Z_:][a-zA-Z0-9_:]*)(\{([^}]*)\})?\s+([-+0-9.eE]+)', line)
        if not m:
            continue
        key = m.group(1)
        try:
            val = float(m.group(4))
        except Exception:
            continue
        vals.setdefault(key, []).append(val)
        label = m.group(3) or ''
        nm = re.search(r'name="([^"]+)"', label)
        if nm:
            names.setdefault(key, []).append(nm.group(1))
    return vals, names

def _first_metric(vals, *keys):
    for key in keys:
        if key in vals and vals[key]:
            return vals[key][0]
    return None

def _sum_metric(vals, *keys):
    for key in keys:
        if key in vals and vals[key]:
            return sum(vals[key])
    return None

def _num_or_none(value):
    try:
        if value is None or value == "":
            return None
        return float(value)
    except Exception:
        return None

def _coerce_str_list(value):
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(v).strip() for v in value if str(v).strip()]
    if isinstance(value, str):
        txt = value.strip()
        if not txt:
            return []
        try:
            import json
            parsed = json.loads(txt)
            if isinstance(parsed, list):
                return [str(v).strip() for v in parsed if str(v).strip()]
        except Exception:
            pass
        return [x.strip() for x in txt.split(',') if x.strip()]
    txt = str(value).strip()
    return [txt] if txt else []


def _coerce_float_list(value):
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        values = value
    elif isinstance(value, str):
        txt = value.strip()
        if not txt:
            return []
        try:
            import json
            parsed = json.loads(txt)
            if isinstance(parsed, list):
                values = parsed
            else:
                values = [txt]
        except Exception:
            values = txt.split(',')
    else:
        values = [value]

    out = []
    for item in values:
        try:
            n = float(item)
            if n == n and n != float('inf') and n != float('-inf'):
                out.append(round(n, 1))
        except Exception:
            continue
    return out


def _first_json_value(data, *paths):
    for path in paths:
        cur = data
        ok = True
        for part in path.split("."):
            if isinstance(cur, dict) and part in cur:
                cur = cur[part]
            else:
                ok = False
                break
        if ok:
            return cur
    return None

def _normalize_json_host_metrics(data):
    # Supports this dashboard's JSON, psutil/glances-style JSON, and custom host agents.
    cpu = _num_or_none(_first_json_value(data, "cpu_percent", "cpu.usage", "cpu.percent", "system.cpu_percent"))
    ram_pct = _num_or_none(_first_json_value(data, "ram_percent", "memory_percent", "mem_percent", "memory.percent", "mem.percent", "system.ram_percent"))
    disk_pct = _num_or_none(_first_json_value(data, "disk_percent", "disk_usage_percent", "disk.percent", "fs.percent", "system.disk_percent"))
    gpu_pct = _num_or_none(_first_json_value(data, "gpu_percent", "gpu.utilization", "gpu.usage", "nvidia.gpu_percent", "system.gpu_percent"))

    ram_total = _num_or_none(_first_json_value(data, "ram_total_gb", "memory_total_gb", "memory.total_gb", "mem.total_gb"))
    disk_total = _num_or_none(_first_json_value(data, "disk_total_gb", "disk.total_gb", "fs.total_gb"))
    gpu_vram_total = _num_or_none(_first_json_value(data, "gpu_vram_total_gb", "gpu.vram_total_gb", "nvidia.vram_total_gb"))

    # Convert byte totals when that is what the remote agent sends.
    ram_total_bytes = _num_or_none(_first_json_value(data, "ram_total_bytes", "memory_total_bytes", "memory.total", "mem.total"))
    disk_total_bytes = _num_or_none(_first_json_value(data, "disk_total_bytes", "disk.total", "fs.total"))
    gpu_total_bytes = _num_or_none(_first_json_value(data, "gpu_memory_total_bytes", "gpu.memory_total", "nvidia.memory_total"))
    if ram_total is None and ram_total_bytes:
        ram_total = ram_total_bytes / (1024 ** 3)
    if disk_total is None and disk_total_bytes:
        disk_total = disk_total_bytes / (1024 ** 3)
    if gpu_vram_total is None and gpu_total_bytes:
        gpu_vram_total = gpu_total_bytes / (1024 ** 3)

    gpus_payload = _first_json_value(data, "gpus", "gpu_devices")
    gpu_names = _coerce_str_list(_first_json_value(data, "gpu_names", "gpus.names"))
    if (not gpu_names) and isinstance(gpus_payload, list):
        for g in gpus_payload:
            if isinstance(g, dict):
                n = g.get("name")
                if n:
                    gpu_names.append(str(n).strip())

    if not gpu_names:
        gpu_name = _first_json_value(data, "gpu_name", "gpu.name", "nvidia.name")
        if isinstance(gpu_name, list):
            gpu_names = [str(x).strip() for x in gpu_name if str(x).strip()]
        elif isinstance(gpu_name, str):
            gpu_names = _coerce_str_list(gpu_name)

    gpu_percents = _coerce_float_list(_first_json_value(data, "gpu_percents", "gpus.percents", "gpus.utilization", "gpus.usage"))
    gpu_temps_c = _coerce_float_list(_first_json_value(data, "gpu_temps_c", "gpu_temps", "gpus.temperatures", "gpu_temperatures_c", "gpus.temps"))

    if not gpu_percents and gpu_pct is not None:
        gpu_percents = [round(gpu_pct, 1)]
    if not gpu_temps_c and isinstance(gpus_payload, list):
        for g in gpus_payload:
            if isinstance(g, dict):
                t = g.get("temp_c") if "temp_c" in g else g.get("temperature_c")
                if t is not None:
                    try:
                        gpu_temps_c.append(round(float(t), 1))
                    except Exception:
                        pass

    if not gpu_percents and isinstance(gpus_payload, list):
        for g in gpus_payload:
            if isinstance(g, dict):
                pct = g.get("percent") if "percent" in g else g.get("util") if isinstance(g.get("util"), (int, float, str)) else g.get("utilization")
                if pct is not None:
                    try:
                        gpu_percents.append(round(float(pct), 1))
                    except Exception:
                        pass

    return {
        'cpu_percent': round(cpu, 1) if cpu is not None else None,
        'ram_percent': round(ram_pct, 1) if ram_pct is not None else None,
        'gpu_percent': round(gpu_pct, 1) if gpu_pct is not None else None,
        'disk_percent': round(disk_pct, 1) if disk_pct is not None else None,
        'ram_total_gb': round(ram_total, 1) if ram_total else None,
        'disk_total_gb': round(disk_total, 1) if disk_total else None,
        'gpu_name': ", ".join(dict.fromkeys([x for x in gpu_names if x])) if gpu_names else None,
        'gpu_names': gpu_names or None,
        'gpu_percents': gpu_percents or None,
        'gpu_temps_c': gpu_temps_c or None,
        'gpu_temp_c': max(gpu_temps_c) if gpu_temps_c else None,
        'gpu_vram_total_gb': round(gpu_vram_total, 1) if gpu_vram_total else None,
        'source': data.get('source', 'remote_agent') if isinstance(data, dict) else 'remote_agent',
    }

def _prometheus_host_metrics(text):
    vals, names = _prom_values(text)
    cpu = _first_metric(vals, 'cpu_percent', 'cpu_utilization_percent', 'homelab_system_cpu_percent', 'node_cpu_usage_percent')
    ram_pct = _first_metric(vals, 'ram_percent', 'ram_usage_percent', 'memory_usage_percent', 'plexai_memory_usage_percent', 'homelab_system_memory_percent')
    ram_total = _first_metric(vals, 'ram_total_bytes', 'memory_total_bytes', 'plexai_memory_total_bytes', 'node_memory_MemTotal_bytes')
    ram_used = _first_metric(vals, 'ram_used_bytes', 'memory_used_bytes', 'plexai_memory_used_bytes')
    if ram_pct is None and ram_total and ram_used:
        ram_pct = (ram_used / ram_total) * 100.0
    disk_pct = _first_metric(vals, 'disk_percent', 'disk_usage_percent', 'plexai_disk_usage_percent', 'homelab_system_disk_percent')
    disk_total = _sum_metric(vals, 'disk_total_bytes', 'plexai_disk_total_bytes')
    disk_used = _sum_metric(vals, 'disk_used_bytes', 'plexai_disk_used_bytes')
    if disk_pct is None and disk_total and disk_used:
        disk_pct = (disk_used / disk_total) * 100.0
    gpu = _first_metric(vals, 'gpu_percent', 'gpu_utilization_percent', 'plexai_gpu_utilization_percent', 'DCGM_FI_DEV_GPU_UTIL')
    gpu_total = _sum_metric(vals, 'gpu_memory_total_bytes', 'plexai_gpu_memory_total_bytes', 'DCGM_FI_DEV_FB_TOTAL')
    gpu_names = names.get('gpu_utilization_percent') or names.get('plexai_gpu_utilization_percent') or names.get('gpu_memory_total_bytes') or names.get('plexai_gpu_memory_total_bytes') or names.get('DCGM_FI_DEV_GPU_UTIL') or []
    gpu_temps = vals.get('DCGM_FI_DEV_GPU_TEMP') or vals.get('gpu_temperature_c') or vals.get('gpu_temp_c') or []
    if gpu_total and gpu_total < 1024 * 1024:
        # NVIDIA DCGM reports framebuffer totals in MiB.
        gpu_total = gpu_total * 1024 * 1024

    return {
        'cpu_percent': round(cpu, 1) if cpu is not None else None,
        'ram_percent': round(ram_pct, 1) if ram_pct is not None else None,
        'gpu_percent': round(gpu, 1) if gpu is not None else None,
        'disk_percent': round(disk_pct, 1) if disk_pct is not None else None,
        'ram_total_gb': round(ram_total / (1024 ** 3), 1) if ram_total else None,
        'disk_total_gb': round(disk_total / (1024 ** 3), 1) if disk_total else None,
        'gpu_name': ', '.join(dict.fromkeys(gpu_names)) if gpu_names else None,
        'gpu_names': _coerce_str_list(gpu_names),
        'gpu_percents': _coerce_float_list(vals.get('DCGM_FI_DEV_GPU_UTIL') or vals.get('gpu_utilization_percent') or vals.get('gpu_percent')),
        'gpu_temps_c': _coerce_float_list(gpu_temps),
        'gpu_temp_c': max(gpu_temps) if gpu_temps else None,
        'gpu_vram_total_gb': round(gpu_total / (1024 ** 3), 1) if gpu_total else None,
        'source': 'prometheus_metrics',
    }

def fetch_remote_host_metrics(url, timeout=1.5):
    if not url:
        return None

    try:
        ctx = ssl._create_unverified_context()
        req = Request(
            url,
            headers={"User-Agent": "HomelabDashboardHostTelemetry/1.0"},
            method="GET",
        )

        with urlopen(req, timeout=timeout, context=ctx) as r:
            body = r.read(65536).decode("utf-8", "ignore")

        try:
            data = json.loads(body)
            if isinstance(data, dict):
                normalized = _normalize_json_host_metrics(data)
                if any(
                    normalized.get(k) is not None
                    for k in ("cpu_percent", "ram_percent", "gpu_percent", "disk_percent")
                ):
                    return normalized
                if data.get("ok") or data.get("status") == "ok":
                    normalized["source"] = data.get("source", "remote_health_only")
                    normalized["error"] = "telemetry endpoint returned health only, not resource metrics"
                    return normalized
        except Exception:
            pass

        return _prometheus_host_metrics(body)

    except Exception as e:
        return {
            "cpu_percent": None,
            "ram_percent": None,
            "gpu_percent": None,
            "disk_percent": None,
            "ram_total_gb": None,
            "disk_total_gb": None,
            "gpu_name": None,
            "gpu_vram_total_gb": None,
            "source": "remote_unavailable",
            "error": str(e)[:120],
        }



def _safe_json_get(url, headers=None, timeout=3, cookie_header=None):
    if not url:
        return None
    req_headers = (headers or {}).copy()
    if cookie_header:
        req_headers["Cookie"] = cookie_header
    try:
        req = Request(url, headers=req_headers, method="GET")
        with urlopen(req, timeout=timeout, context=ssl._create_unverified_context()) as r:
            payload = r.read(262144).decode("utf-8", "ignore")
        return json.loads(payload)
    except Exception:
        return None


def _cookie_pairs_from_input(value):
    pairs = []
    if not value:
        return pairs

    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return pairs
        for chunk in raw.split(";"):
            chunk = chunk.strip()
            if "=" not in chunk:
                continue
            name, val = chunk.split("=", 1)
            name = name.strip()
            if not name:
                continue
            pairs.append((name, val.strip().strip("\"")))
        return pairs

    if isinstance(value, list):
        items = value
    elif isinstance(value, dict):
        if isinstance(value.get("cookies"), list):
            items = value.get("cookies")
        elif isinstance(value.get("cookie_header"), str):
            return _cookie_pairs_from_input(value.get("cookie_header"))
        else:
            items = [value]
    else:
        return pairs

    for item in items:
        if not isinstance(item, dict):
            continue
        name = (item.get("name") or item.get("Name") or "").strip()
        value = (item.get("value") or item.get("Value") or "").strip()
        if name and value:
            pairs.append((name, value))
    return pairs


def _cookie_header_from_pairs(pairs):
    return "; ".join([f"{name}={value}" for name, value in pairs if name and value is not None])


def _normalize_cookie_from_payload(payload):
    return _cookie_header_from_pairs(_cookie_pairs_from_input(payload))


def _climate_cookie_header():
    if CLIMATE_COOKIE_HEADER:
        normalized = _normalize_cookie_from_payload(CLIMATE_COOKIE_HEADER)
        if normalized:
            return normalized

    if CLIMATE_COOKIE_JSON:
        try:
            raw = json.loads(CLIMATE_COOKIE_JSON)
        except Exception:
            raw = None
        if raw is not None:
            normalized = _normalize_cookie_from_payload(raw)
            if normalized:
                return normalized

    if not CLIMATE_COOKIE_FILE:
        return ""
    p = Path(CLIMATE_COOKIE_FILE).expanduser()
    if not p.exists():
        return ""

    try:
        payload = json.loads(p.read_text())
    except Exception:
        return ""
    normalized = _normalize_cookie_from_payload(payload)
    return normalized or ""


def _persist_cookie_header(raw_cookie):
    pairs = _cookie_pairs_from_input(raw_cookie)
    if not pairs:
        return False, "No cookie pairs found in input."
    p = Path(CLIMATE_COOKIE_FILE).expanduser()
    p.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "saved_at": _now_iso(),
        "cookies": [{"name": name, "value": value} for name, value in pairs],
    }
    p.write_text(json.dumps(payload, indent=2, sort_keys=True))
    try:
        p.chmod(0o600)
    except Exception:
        pass
    return True, _cookie_header_from_pairs(pairs)
def _to_bool(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        v = value.strip().lower()
        return v in {"1", "true", "yes", "on", "running", "active"}
    return False


def _to_float(value):
    try:
        if value is None or value == "":
            return None
        return float(value)
    except Exception:
        return None


def _percent(value):
    n = _to_float(value)
    if n is None:
        return None
    if 0 <= n <= 1:
        n = n * 100.0
    return max(0.0, min(100.0, n))


def _format_eta(v):
    if v is None:
        return ""
    if isinstance(v, (int, float)):
        secs = int(v)
        if secs <= 0:
            return "0m"
        mins = secs // 60
        hrs = mins // 60
        mins = mins % 60
        if hrs:
            return f"{hrs}h {mins}m"
        return f"{mins}m"
    s = str(v).strip()
    if not s:
        return ""
    if re.match(r"^\\d+$", s):
        return _format_eta(int(s))
    return s


def _norm_queue_records(payload, source):
    if payload is None:
        return []
    if isinstance(payload, list):
        raw = payload
    elif isinstance(payload, dict):
        raw = payload.get("records") or payload.get("queue") or payload.get("items") or []
    else:
        return []
    if not isinstance(raw, list):
        return []

    out = []
    for item in raw:
        if not isinstance(item, dict):
            continue

        title = (
            item.get("title")
            or item.get("seriesTitle")
            or item.get("movieTitle")
            or item.get("episodeTitle")
            or item.get("name")
            or _first_json_value(item, "series.title")
            or _first_json_value(item, "movie.title")
            or ""
        )
        title = str(title).strip() if title is not None else ""
        if not title:
            continue

        progress = _percent(item.get("progress"))
        if progress is None:
            progress = _percent(item.get("percentComplete"))
        if progress is None:
            progress = _percent(item.get("progresspercentage"))
        if progress is None:
            progress = _percent(item.get("queueProgress"))
        if progress is None:
            continue

        eta = _format_eta(
            item.get("eta")
            or item.get("timeleft")
            or item.get("timeLeft")
            or item.get("estimatedCompletionTime")
            or item.get("estimatedCompletionTimeUtc")
        )
        out.append({
            "title": title,
            "source": source,
            "progress": round(progress, 1),
            "eta": eta or "",
        })

    return out


def _collect_download_queue():
    results = []
    for source, base, key in (
        ("Sonarr", SONARR_API_URL, SONARR_API_KEY),
        ("Radarr", RADARR_API_URL, RADARR_API_KEY),
    ):
        if not base:
            continue
        for path in ("/api/v3/queue", "/api/queue"):
            endpoint = f"{base}{path}"
            if key and "apikey=" not in endpoint:
                endpoint = f"{endpoint}{'&' if '?' in endpoint else '?'}apikey={key}"
            payload = _safe_json_get(endpoint)
            if payload is None:
                continue
            rows = _norm_queue_records(payload, source)
            if rows:
                results.extend(rows)
                break
    return results



def _fetch_climate_payload(auth_mode=None, cookie_header_override=None):
    if not CLIMATE_URL:
        return {
            "status": "unavailable",
            "message": "CLIMATE_URL is not configured",
            "current": None,
            "target": None,
            "humidity": None,
            "mode": None,
            "hvacRunning": False,
        }

    mode = (auth_mode or CLIMATE_AUTH_MODE or "").lower()
    headers = {
        "User-Agent": "HomelabMissionControl/1.0",
    }

    if mode == "authorization":
        if CLIMATE_API_KEY:
            if CLIMATE_API_KEY.lower().startswith("bearer "):
                headers["Authorization"] = CLIMATE_API_KEY
            else:
                headers["Authorization"] = f"Bearer {CLIMATE_API_KEY}"
    elif CLIMATE_API_KEY:
        headers["x-api-key"] = CLIMATE_API_KEY

    cookie_header = ""
    if mode == "cookie":
        if cookie_header_override is not None:
            cookie_header = _cookie_header_from_pairs(_cookie_pairs_from_input(cookie_header_override))
        else:
            cookie_header = _climate_cookie_header()
        if not cookie_header:
            return {
                "status": "unavailable",
                "message": "cookie auth requires a configured cookie header/file/json input",
                "current": None,
                "target": None,
                "humidity": None,
                "mode": None,
                "hvacRunning": False,
            }

    if mode == "cookie":
        payload = _safe_json_get(CLIMATE_URL, headers=headers, timeout=3, cookie_header=cookie_header)
    else:
        payload = _safe_json_get(CLIMATE_URL, headers=headers, timeout=3)

    if not isinstance(payload, dict):
        return {
            "status": "unavailable",
            "message": "Failed to read climate payload",
            "current": None,
            "target": None,
            "humidity": None,
            "mode": None,
            "hvacRunning": False,
        }

    current = _to_float(_first_json_value(payload, "current", "currentTemperature", "current_temperature", "temperature", "sensor.temperature", "data.current.temperature"))
    target = _to_float(_first_json_value(payload, "target", "targetTemperature", "target_temperature", "setpoint.temperature", "data.target.temperature"))
    humidity = _to_float(_first_json_value(payload, "humidity", "hum", "humidity_percentage", "relativeHumidity", "data.humidity"))
    mode = _first_json_value(payload, "mode", "hvacMode", "systemMode", "state", "modeLabel")
    hvac_running = _to_bool(_first_json_value(payload, "hvacRunning", "hvac_running", "running", "active"))

    if current is None and target is None and humidity is None:
        return {
            "status": "empty",
            "message": "Climate endpoint returned no readable metrics",
            "current": None,
            "target": None,
            "humidity": None,
            "mode": (mode or "") if mode else None,
            "hvacRunning": bool(hvac_running),
        }

    return {
        "status": "ok",
        "current": current,
        "target": target,
        "humidity": humidity,
        "mode": (mode or "off").lower() if isinstance(mode, str) else None,
        "hvacRunning": bool(hvac_running),
    }
def _now_iso():
    return datetime.now().replace(microsecond=0).isoformat()



def extract_title(html):
    m = re.search(r"<title[^>]*>(.*?)</title>", html, re.I | re.S)
    return re.sub(r"\s+"," ",m.group(1)).strip()[:100] if m else ""

def guess_name(title,body,host,port):
    blob=(title+" "+body[:3000]).lower()
    for name,keys in SERVICE_HINTS:
        if any(k in blob for k in keys): return name
    return title or f"{host}:{port}"

def scan_one(host,port):
    ok,_,_=tcp_open(host,port,SCAN_TIMEOUT)
    if not ok: return None
    for scheme in (["https","http"] if port in HTTPS_PORTS else ["http","https"]):
        url=f"{scheme}://{host}:{port}/" if port not in (80,443) else f"{scheme}://{host}/"
        try:
            ctx=ssl._create_unverified_context()
            with urlopen(Request(url,headers={"User-Agent":"HomelabDashboardScan/2.1"}),timeout=1.0,context=ctx) as r:
                body=r.read(4096).decode("utf-8","ignore")
                title=extract_title(body)
                return {"name":guess_name(title,body,host,port),"title":title,"url":url,"host":host,"port":port,"status_code":r.status,"online":True}
        except HTTPError as e:
            return {"name":f"HTTP {e.code} {host}:{port}","title":"","url":url,"host":host,"port":port,"status_code":e.code,"online":True}
        except Exception:
            continue
    return {"name":f"TCP {host}:{port}","title":"","url":f"tcp://{host}:{port}","host":host,"port":port,"status_code":None,"online":True}

def run_scan():
    payload=load_discovery_payload()
    hidden=set(payload.get("hidden_urls",[]))
    known={i.get("url") for i in load_items() if i.get("url")} | hidden
    prev={s.get("url"):s for s in payload.get("sites",[]) if s.get("url") and s.get("url") not in hidden}
    found={}; st=time.time()
    hosts=[f"{LAN_CIDR_PREFIX}.{i}" for i in range(1,255)]
    with ThreadPoolExecutor(max_workers=128) as ex:
        futs=[ex.submit(scan_one,h,p) for h in hosts for p in SCAN_PORTS]
        for fut in as_completed(futs):
            site=fut.result()
            if not site or site["url"] in known: continue
            old=prev.get(site["url"],{})
            site["first_seen"]=old.get("first_seen") or now()
            site["last_seen"]=now()
            found[site["url"]]=site
    for url,old in prev.items():
        if url not in found:
            old=dict(old); old["online"]=False; found[url]=old
    new_payload={
        "updated":now(),
        "duration_seconds":round(time.time()-st,1),
        "count":len(found),
        "online":sum(1 for s in found.values() if s.get("online")),
        "hidden_urls":sorted(hidden),
        "sites":sorted(found.values(),key=lambda x:(not x.get("online"),x.get("host",""),x.get("port",0))),
    }
    save_discovery_payload(new_payload)
    return new_payload

@app.route("/health")
def health(): return jsonify({"status":"ok","version":"2.1"})

@app.route("/metrics")
def metrics():
    """Prometheus-format metrics endpoint for VictoriaMetrics scraping."""
    import shutil

    def label_value(value):
        return str(value or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")

    def system_metrics():
        try:
            import psutil
            cpu_percent = psutil.cpu_percent(interval=0.1)
            mem = psutil.virtual_memory()
            disk = psutil.disk_usage("/")
            return {
                "cpu_percent": float(cpu_percent),
                "memory_percent": float(mem.percent),
                "memory_available_bytes": int(mem.available),
                "disk_percent": float(disk.percent),
                "disk_free_bytes": int(disk.free),
            }
        except Exception:
            # Keep /metrics alive even when psutil is not installed.
            disk = shutil.disk_usage("/")
            return {
                "cpu_percent": -1.0,
                "memory_percent": -1.0,
                "memory_available_bytes": -1,
                "disk_percent": round((disk.used / disk.total) * 100, 2) if disk.total else -1,
                "disk_free_bytes": int(disk.free),
            }

    status_payload = build_status_payload(force=False, publish_changes=False)
    services = [s for s in status_payload["services"] if s.get("source") != "scan"]

    online_count = sum(1 for s in services if s.get("ok"))
    total_count = len(services)
    sysm = system_metrics()

    lines = [
        "# HELP homelab_services_total Total monitored services",
        "# TYPE homelab_services_total gauge",
        f"homelab_services_total {total_count}",
        "# HELP homelab_services_online Services currently reachable",
        "# TYPE homelab_services_online gauge",
        f"homelab_services_online {online_count}",
        f"homelab_services_offline {total_count - online_count}",
        f"homelab_system_cpu_percent {sysm['cpu_percent']}",
        f"homelab_system_memory_percent {sysm['memory_percent']}",
        f"homelab_system_memory_available_bytes {sysm['memory_available_bytes']}",
        f"homelab_system_disk_percent {sysm['disk_percent']}",
        f"homelab_system_disk_free_bytes {sysm['disk_free_bytes']}",
    ]

    # Per-service metrics
    for svc in services:
        safe_id = re.sub(r'[^a-zA-Z0-9_]', '_', svc.get('id', 'unknown'))
        name = label_value(svc.get("name", ""))
        group = label_value(svc.get("group", ""))
        online = 1 if svc.get('ok') else 0
        latency = svc.get('latency_ms', 0) or 0
        lines.append(f'homelab_service_up{{id="{safe_id}",name="{name}",group="{group}"}} {online}')
        lines.append(f'homelab_service_latency_ms{{id="{safe_id}",name="{name}",group="{group}"}} {latency}')

    return Response("\n".join(lines) + "\n", mimetype="text/plain; version=0.0.4")

@app.route("/api/status")
def api_status():
    force = request.args.get("force") == "1"
    return jsonify(build_status_payload(force=force, publish_changes=True))

@app.route("/api/hosts")
def api_hosts():
    hosts = []
    for host in HOSTS:
        item = {
            "id": host["id"],
            "name": host["name"],
            "host": host["host"],
            "online": False,
            "cpu_percent": None,
            "ram_percent": None,
            "gpu_percent": None,
            "disk_percent": None,
            "ram_total_gb": None,
            "disk_total_gb": None,
            "gpu_name": None,
            "gpu_vram_total_gb": None,
            "source": "none",
            "updated_at": now(),
        }

        online = (
            tcp_open(host["host"], 22, timeout=0.35)[0]
            or tcp_open(host["host"], 80, timeout=0.35)[0]
            or tcp_open(host["host"], 3389, timeout=0.35)[0]
            or tcp_open(host["host"], 32400, timeout=0.35)[0]
        )

        item["online"] = bool(online)

        if host.get("local"):
            item.update(local_resource_metrics())
        else:
            metrics = fetch_remote_host_metrics(host.get("telemetry_url"))
            if metrics:
                item.update(metrics)

        hosts.append(item)

    return jsonify({
        "generated_at": now(),
        "hosts": hosts,
    })


@app.route("/api/queue")
def api_queue():
    return jsonify(_collect_download_queue())


@app.route("/api/climate")
def api_climate():
    payload = _fetch_climate_payload()
    return jsonify(payload)




@app.route("/api/climate/session", methods=["POST"])
def api_climate_session():
    auth_error = require_admin_response()
    if auth_error: return auth_error
    payload = request.get_json(force=True, silent=True) or {}
    raw_cookie = (
        payload.get("cookie_header") or payload.get("cookie") or payload.get("cookie_json") or payload.get("cookieJson") or payload.get("cookies")
    )
    if not raw_cookie and not payload:
        return jsonify({"status": "error", "message": "No JSON body provided."}), 400

    if not raw_cookie:
        return jsonify({"status": "error", "message": "No cookie source found in request."}), 400

    saved, saved_cookie = _persist_cookie_header(raw_cookie)
    if not saved:
        return jsonify({"status": "error", "message": saved_cookie}), 400

    if not CLIMATE_URL:
        return jsonify({"status": "ok", "message": "Cookie saved; configure CLIMATE_URL and call /api/climate"})

    probe = _fetch_climate_payload(auth_mode="cookie", cookie_header_override=saved_cookie)
    if probe.get("status") not in {"ok", "empty"}:
        return (
            jsonify({"status": "error", "message": "Saved cookie, but climate fetch is still unavailable.", "probe": probe}),
            502,
        )

    return jsonify({"status": "ok", "message": "Cookie saved and climate fetch validated.", "probe": probe})
@app.route("/api/events")
def api_events():
    """Feed Hermes activity from Redis stream for the Mission Control UI."""
    r = get_redis()
    if not r:
        return jsonify([])

    out = []
    try:
        for entry_id, fields in r.xrevrange(TELEMETRY_STREAM, count=40):
            try:
                event = json.loads(fields.get("event", "{}"))
            except Exception:
                continue

            level = str(event.get("level") or "info").lower()
            if level not in {"info", "ok", "warn", "err"}:
                level = "info"

            time_val = (
                event.get("time")
                or event.get("timestamp")
                or event.get("ts")
                or event.get("created_at")
                or event.get("date")
                or event.get("when")
            )
            if time_val is None and isinstance(entry_id, str) and ":" in entry_id:
                try:
                    time_ms = int(entry_id.split(":")[0])
                    time_val = time_ms / 1000
                except Exception:
                    pass

            msg = event.get("msg") or event.get("message") or event.get("event") or event.get("text") or ""
            if not isinstance(msg, str):
                msg = json.dumps(msg)

            out.append({
                "time": time_val,
                "level": level,
                "msg": msg,
                "channel": str(event.get("_channel") or fields.get("channel") or fields.get("source") or "activity"),
            })

        return jsonify(out)
    except Exception:
        return jsonify([])


@app.route("/api/items",methods=["GET","POST"])
def api_items():
    if request.method=="GET": return jsonify({"items":load_items()})
    auth_error = require_admin_response()
    if auth_error: return auth_error
    data=request.get_json(force=True,silent=True) or {}; items=load_items()
    item={
        "id":normalize_id(data.get("name") or data.get("url")),
        "name":(data.get("name") or "New Monitor").strip(),
        "group":(data.get("group") or "Manual").strip(),
        "kind":(data.get("kind") or "http").strip(),
        "host":(data.get("host") or "").strip(),
        "port":int(data["port"]) if str(data.get("port","")).strip().isdigit() else None,
        "url":(data.get("url") or "").strip(),
        "notes":(data.get("notes") or "").strip(),
        "mac":(data.get("mac") or "").strip(),
        "broadcast":(data.get("broadcast") or "").strip(),
        "fix_url":(data.get("fix_url") or "").strip(),
        "restart_url":(data.get("restart_url") or "").strip(),
        "restart_key":(data.get("restart_key") or "").strip()
    }
    items.append(item); save_items(items)
    # If a scanned item is promoted to the dashboard, hide it from the scanned-only section.
    if item.get("url"):
        d=load_discovery_payload(); hidden=set(d.get("hidden_urls",[])); hidden.add(item["url"]); d["hidden_urls"]=sorted(hidden); d["sites"]=[s for s in d.get("sites",[]) if s.get("url") != item["url"]]; save_discovery_payload(d)
    return jsonify({"status":"ok","item":item})

@app.route("/api/items/<item_id>",methods=["DELETE"])
def api_delete_item(item_id):
    auth_error = require_admin_response()
    if auth_error: return auth_error
    items=load_items(); new=[i for i in items if i.get("id")!=item_id]
    save_items(new)
    return jsonify({"status":"ok","removed":len(items)-len(new)})

@app.route("/api/items/<item_id>",methods=["PATCH"])
def api_update_item(item_id):
    auth_error = require_admin_response()
    if auth_error: return auth_error
    data=request.get_json(force=True,silent=True) or {}
    allowed={"group","order","notes","name","host","port","url","kind","mac","broadcast","fix_url","restart_url","restart_key"}
    items=load_items(); updated=None
    for item in items:
        if item.get("id") == item_id:
            for key,value in data.items():
                if key not in allowed: continue
                if key == "port": item[key]=int(value) if str(value).strip().isdigit() else None
                elif key == "order":
                    try: item[key]=int(value)
                    except Exception: item.pop(key, None)
                else: item[key]=(value or "").strip() if isinstance(value,str) else value
            updated=item; break
    if not updated: return jsonify({"status":"error","error":"item not found"}),404
    save_items(items); return jsonify({"status":"ok","item":updated})

@app.route("/api/items/order",methods=["PATCH"])
def api_reorder_items():
    auth_error = require_admin_response()
    if auth_error: return auth_error
    data=request.get_json(force=True,silent=True) or {}; ids=data.get("ids") or []
    if not isinstance(ids,list): return jsonify({"status":"error","error":"ids must be a list"}),400
    order={str(item_id):idx for idx,item_id in enumerate(ids)}; items=load_items()
    for item in items:
        if item.get("id") in order: item["order"]=order[item.get("id")]
    save_items(items); return jsonify({"status":"ok","count":len(order)})


@app.route("/api/items/<item_id>/fix",methods=["POST"])
def api_fix_item(item_id):
    auth_error = require_admin_response()
    if auth_error: return auth_error
    item=find_item(item_id)
    if not item: return jsonify({"status":"error","error":"item not found"}),404
    return jsonify(fix_item(item))

@app.route("/api/items/<item_id>/restart",methods=["POST"])
def api_restart_item(item_id):
    auth_error = require_admin_response()
    if auth_error: return auth_error
    item=find_item(item_id)
    if not item: return jsonify({"status":"error","error":"item not found"}),404
    return jsonify(restart_item(item))

@app.route("/api/fix",methods=["POST"])
def api_fix_adhoc():
    auth_error = require_admin_response()
    if auth_error: return auth_error
    data=request.get_json(force=True,silent=True) or {}
    if not data: return jsonify({"status":"error","error":"missing item"}),400
    return jsonify(fix_item(data))

@app.route("/api/discovered",methods=["DELETE"])
def api_delete_discovered():
    auth_error = require_admin_response()
    if auth_error: return auth_error
    data=request.get_json(force=True,silent=True) or {}
    url=(data.get("url") or request.args.get("url") or "").strip()
    if not url: return jsonify({"status":"error","error":"missing url"}),400
    d=load_discovery_payload(); hidden=set(d.get("hidden_urls",[])); hidden.add(url)
    d["hidden_urls"]=sorted(hidden)
    before=len(d.get("sites",[])); d["sites"]=[s for s in d.get("sites",[]) if s.get("url") != url]
    save_discovery_payload(d)
    return jsonify({"status":"ok","hidden":url,"removed":before-len(d.get("sites",[]))})

@app.route("/api/scan")
def api_scan():
    if not SCAN_ENABLED:
        return jsonify({"status":"disabled","error":"network scan disabled; set SCAN_ENABLED=true to enable"}), 403
    return jsonify({"status":"ok",**run_scan()})

@app.route("/api/agents/view")
def api_agents_view():
    """Compact Agent's View payload: live service/agent health plus telemetry tail."""
    status_payload = build_status_payload(force=False, publish_changes=False)
    services = status_payload.get("services", [])
    agents = []
    for svc in services:
        name = svc.get("name") or svc.get("id") or "unknown"
        group = svc.get("group") or "Manual"
        is_agentish = any(token in (name + " " + group).lower() for token in ["agent", "hermes", "bot", "cron", "watch", "ai"])
        if is_agentish:
            agents.append({
                "id": svc.get("id"),
                "name": name,
                "group": group,
                "state": "online" if svc.get("ok") else "blocked",
                "detail": svc.get("detail"),
                "latency_ms": svc.get("latency_ms"),
                "target": svc.get("url") or svc.get("host"),
            })
    if not agents:
        agents = [{
            "id": "infra-watch",
            "name": "InfraWatchBot",
            "group": "Homelab Mission Control",
            "state": "online" if status_payload.get("ok_count", 0) else "blocked",
            "detail": f"Monitoring {status_payload.get('count', 0)} services",
            "latency_ms": None,
            "target": "/api/status",
        }]

    events = []
    r = get_redis()
    if r:
        try:
            for entry_id, fields in r.xrevrange(TELEMETRY_STREAM, count=12):
                event = json.loads(fields.get("event", "{}"))
                event["_stream_id"] = entry_id
                event["_channel"] = fields.get("channel", "unknown")
                events.append(event)
        except Exception:
            events = []
    return jsonify({
        "status": "ok",
        "generated_at": now(),
        "summary": {
            "agents_total": len(agents),
            "agents_online": sum(1 for a in agents if a.get("state") == "online"),
            "services_total": status_payload.get("count", 0),
            "services_online": status_payload.get("ok_count", 0),
        },
        "agents": agents,
        "events": events,
    })

@app.route("/api/json-render/widgets")
def api_json_render_widgets():
    """Safe JSON Render widgets consumed by the dashboard; no arbitrary JS execution."""
    av = api_agents_view().get_json()
    tools = [
        {"title": "Agent's View", "status": "deployed", "tone": "green", "detail": f"{av['summary']['agents_online']} / {av['summary']['agents_total']} agents online", "endpoint": "/api/agents/view"},
        {"title": "JSON Render", "status": "deployed", "tone": "blue", "detail": "Schema-driven dashboard widgets enabled", "endpoint": "/api/json-render/widgets"},
        {"title": "Puppeteer", "status": "ready", "tone": "yellow", "detail": "Browser verification workflow ready for screenshots/click tests", "endpoint": "/health"},
    ]
    return jsonify({
        "schema": "homelab.widgets.v1",
        "generated_at": now(),
        "widgets": [
            {"type": "stat-grid", "title": "Agent's View", "items": [
                {"label": "Agents", "value": f"{av['summary']['agents_online']} / {av['summary']['agents_total']}", "tone": "green"},
                {"label": "Services", "value": f"{av['summary']['services_online']} / {av['summary']['services_total']}", "tone": "blue"},
                {"label": "Events", "value": str(len(av.get('events', []))), "tone": "purple"},
            ]},
            {"type": "tool-cards", "title": "Deployment Stack", "items": tools},
        ]
    })

# ─── Telemetry API Endpoints ─────────────────────────────────────────
@app.route("/api/telemetry/ingest", methods=["POST"])
def api_telemetry_ingest():
    auth_error = require_admin_response()
    if auth_error: return auth_error
    """Ingest telemetry event from external sources (Hermes, agents, scripts)."""
    data = request.get_json(force=True, silent=True) or {}
    channel = data.get("channel", "scripts")  # services, agents, scripts, system
    event = data.get("event", {})
    
    if not isinstance(event, dict):
        return jsonify({"status": "error", "error": "event must be an object"}), 400
    
    # Add source info
    event.setdefault("source", request.headers.get("X-Source", "unknown"))
    event.setdefault("source_ip", request.remote_addr)
    
    ok = publish_telemetry(channel, event)
    if ok:
        return jsonify({"status": "ok", "event_id": event.get("id")})
    return jsonify({"status": "error", "error": "Failed to publish to Redis"}), 500

@app.route("/api/telemetry/stream")
def api_telemetry_stream():
    """Server-Sent Events stream for real-time telemetry."""
    def event_stream():
        r = get_redis()
        if not r:
            yield "data: {\"error\": \"Redis unavailable\"}\n\n"
            return
        
        pubsub = r.pubsub(ignore_subscribe_messages=True)
        pubsub.subscribe(*TELEMETRY_CHANNELS.values())

        # Send initial heartbeat, then poll Redis with a timeout so the stream
        # periodically yields. This prevents long-lived SSE clients from making
        # the HTTP worker look idle while waiting for events.
        yield f"data: {json.dumps({'type': 'heartbeat', 'timestamp': datetime.now().isoformat()})}\n\n"

        try:
            while True:
                message = pubsub.get_message(timeout=25)
                if message and message.get("type") == "message":
                    yield f"data: {message['data']}\n\n"
                else:
                    yield f": heartbeat {datetime.now().isoformat()}\n\n"
        except GeneratorExit:
            pass
        finally:
            pubsub.close()
    
    return Response(
        stream_with_context(event_stream()),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        }
    )

@app.route("/api/telemetry/history")
def api_telemetry_history():
    """Get recent telemetry events from Redis Stream."""
    r = get_redis()
    if not r:
        return jsonify({"status": "error", "error": "Redis unavailable"}), 503
    
    count = min(int(request.args.get("count", "100")), STREAM_MAX_LEN)
    try:
        events = r.xrevrange(TELEMETRY_STREAM, count=count)
        result = []
        for entry_id, fields in events:
            try:
                event = json.loads(fields.get("event", "{}"))
                event["_stream_id"] = entry_id
                event["_channel"] = fields.get("channel", "unknown")
                result.append(event)
            except Exception:
                pass
        return jsonify({"status": "ok", "events": result})
    except Exception as e:
        return jsonify({"status": "error", "error": str(e)}), 500


@app.route("/architecture-index.html")
def architecture_index():
    page = Path(__file__).with_name("architecture-index.html")
    if not page.exists():
        return Response("Architecture page missing", status=404, mimetype="text/plain")
    return Response(page.read_text(encoding="utf-8"), mimetype="text/html")

@app.route("/")
def index():
    ensure_files()
    html=(INDEX_HTML.replace("__REFRESH__", str(REFRESH_SECONDS))
        .replace("__ARCH_PORT__", str(ARCHITECTURE_PORT))
        .replace("__PROJ_PORT__", str(PROJECTS_PORT)))
    return Response(html, mimetype="text/html")

INDEX_HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Mission Control</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Chakra+Petch:wght@500;600;700&family=IBM+Plex+Mono:wght@400;500;600&family=Inter:wght@400;500;600&display=swap" rel="stylesheet">
<style>
  :root {
    --ink: #0B0F1A;
    --panel: #121828;
    --panel-2: #0F1522;
    --line: #1F2A40;
    --amber: #FFB454;
    --amber-dim: rgba(255,180,84,0.14);
    --ok: #3DDC97;
    --ok-dim: rgba(61,220,151,0.12);
    --warn: #FFB454;
    --down: #FF6B6B;
    --down-dim: rgba(255,107,107,0.12);
    --text: #E7ECF5;
    --muted: #8B96AC;
    --mono: 'IBM Plex Mono', monospace;
    --display: 'Chakra Petch', sans-serif;
    --body: 'Inter', sans-serif;
  }
  * { margin: 0; padding: 0; box-sizing: border-box; }
  html { scrollbar-color: var(--line) var(--ink); }
  body {
    background: var(--ink);
    color: var(--text);
    font-family: var(--body);
    min-height: 100vh;
    background-image:
      radial-gradient(1200px 500px at 80% -10%, rgba(255,180,84,0.05), transparent),
      radial-gradient(900px 400px at 10% 110%, rgba(61,220,151,0.04), transparent);
  }
  a { color: inherit; }

  header {
    display: flex; align-items: center; justify-content: space-between;
    padding: 20px 28px 0;
    flex-wrap: wrap; gap: 12px;
  }
  .brand { display: flex; align-items: center; gap: 14px; }
  .brand-mark {
    width: 40px; height: 40px; border-radius: 10px;
    border: 1px solid var(--line);
    background: var(--panel);
    display: grid; place-items: center;
    position: relative; overflow: hidden;
  }
  .brand-mark::after {
    content: '';
    position: absolute; inset: 0;
    background: conic-gradient(from 0deg, transparent 0 300deg, rgba(255,180,84,0.5) 340deg, transparent 360deg);
    animation: sweep 4s linear infinite;
  }
  .brand-mark span { position: relative; z-index: 1; font-family: var(--display); font-weight: 700; color: var(--amber); }
  @keyframes sweep { to { transform: rotate(360deg); } }
  h1 { font-family: var(--display); font-size: 20px; font-weight: 700; letter-spacing: 0.06em; text-transform: uppercase; }
  .subtitle { font-family: var(--mono); font-size: 11px; color: var(--muted); letter-spacing: 0.08em; }
  .clock { text-align: right; }
  .clock .time { font-family: var(--mono); font-size: 22px; font-weight: 600; color: var(--text); font-variant-numeric: tabular-nums; }
  .clock .date { font-family: var(--mono); font-size: 11px; color: var(--muted); letter-spacing: 0.06em; }

  .strip {
    margin: 18px 28px 0;
    border: 1px solid var(--line);
    border-radius: 12px;
    background: var(--panel-2);
    display: flex; align-items: stretch;
    overflow: hidden;
    flex-wrap: wrap;
  }
  .strip .cell {
    flex: 1 1 140px;
    padding: 12px 18px;
    border-right: 1px solid var(--line);
    min-width: 130px;
  }
  .strip .cell:last-child { border-right: none; }
  .cell .k { font-family: var(--mono); font-size: 10px; letter-spacing: 0.12em; text-transform: uppercase; color: var(--muted); }
  .cell .v { font-family: var(--mono); font-size: 18px; font-weight: 600; margin-top: 2px; font-variant-numeric: tabular-nums; }
  .cell .v .unit { font-size: 11px; color: var(--muted); font-weight: 400; }
  .v.good { color: var(--ok); }
  .v.warn { color: var(--warn); }
  .v.bad { color: var(--down); }

  main {
    display: grid;
    grid-template-columns: 1.6fr 1fr;
    gap: 18px;
    padding: 18px 28px 40px;
  }
  @media (max-width: 980px) { main { grid-template-columns: 1fr; } }

  section.panel {
    background: var(--panel);
    border: 1px solid var(--line);
    border-radius: 14px;
    padding: 18px 18px 16px;
  }
  .panel-head {
    display: flex; align-items: baseline; justify-content: space-between;
    margin-bottom: 14px;
  }
  .panel-head h2 {
    font-family: var(--display); font-size: 13px; font-weight: 600;
    letter-spacing: 0.14em; text-transform: uppercase; color: var(--text);
  }
  .panel-head .meta { font-family: var(--mono); font-size: 11px; color: var(--muted); }

  .services { display: grid; grid-template-columns: repeat(auto-fill, minmax(210px, 1fr)); gap: 12px; }
  .svc {
    border: 1px solid var(--line);
    background: var(--panel-2);
    border-radius: 12px;
    padding: 14px;
    display: flex; flex-direction: column; gap: 10px;
    transition: border-color .2s, transform .15s;
    cursor: default;
  }
  .svc:hover { border-color: #2C3A57; transform: translateY(-1px); }
  .svc.link { cursor: pointer; text-decoration: none; }
  .svc-top { display: flex; align-items: center; justify-content: space-between; }
  .svc-name { font-family: var(--display); font-size: 14px; font-weight: 600; letter-spacing: 0.03em; }
  .svc-cat { font-family: var(--mono); font-size: 10px; color: var(--muted); letter-spacing: 0.08em; text-transform: uppercase; }
  .dot { width: 9px; height: 9px; border-radius: 50%; position: relative; flex: none; }
  .dot.ok { background: var(--ok); box-shadow: 0 0 0 0 rgba(61,220,151,0.5); animation: pulse-ok 2.4s infinite; }
  .dot.warn { background: var(--warn); }
  .dot.down { background: var(--down); animation: blink 1s steps(2) infinite; }
  @keyframes pulse-ok { 0% { box-shadow: 0 0 0 0 rgba(61,220,151,0.45); } 70% { box-shadow: 0 0 0 7px rgba(61,220,151,0); } 100% { box-shadow: 0 0 0 0 rgba(61,220,151,0); } }
  @keyframes blink { 50% { opacity: 0.35; } }
  .svc-stats { display: flex; justify-content: space-between; font-family: var(--mono); font-size: 11px; color: var(--muted); }
  .svc-stats b { color: var(--text); font-weight: 500; }
  .svc-bar { height: 3px; border-radius: 2px; background: var(--line); overflow: hidden; }
  .svc-bar i { display: block; height: 100%; background: var(--ok); border-radius: 2px; transition: width .6s ease; }
  .svc.state-down .svc-bar i { background: var(--down); }
  .svc.state-warn .svc-bar i { background: var(--warn); }

  .hosts { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; }
  .host-card { border: 1px solid var(--line); background: var(--panel-2); border-radius: 12px; padding: 13px; }
  .host-title { display: flex; justify-content: space-between; gap: 10px; font-family: var(--display); font-weight: 600; margin-bottom: 9px; }
  .host-row { display: flex; justify-content: space-between; gap: 12px; padding: 5px 0; border-top: 1px solid var(--line); font-family: var(--mono); font-size: 11px; color: var(--muted); }
  .host-row b { color: var(--text); font-weight: 500; text-align: right; }
  .gauges { display: grid; grid-template-columns: repeat(auto-fit, minmax(120px, 1fr)); gap: 12px; }
  .gauge { text-align: center; padding: 8px 4px 4px; }
  .ring { width: 92px; height: 92px; margin: 0 auto; position: relative; }
  .ring svg { transform: rotate(-90deg); }
  .ring .track { stroke: var(--line); }
  .ring .fill { stroke: var(--ok); stroke-linecap: round; transition: stroke-dashoffset .8s ease, stroke .4s; }
  .ring.warn .fill { stroke: var(--warn); }
  .ring.bad .fill { stroke: var(--down); }
  .ring .num {
    position: absolute; inset: 0; display: grid; place-items: center;
    font-family: var(--mono); font-size: 17px; font-weight: 600; font-variant-numeric: tabular-nums;
  }
  .gauge .lbl { font-family: var(--mono); font-size: 10px; letter-spacing: 0.12em; text-transform: uppercase; color: var(--muted); margin-top: 6px; }
  .gauge .sub { font-family: var(--mono); font-size: 10px; color: var(--muted); opacity: .8; }

  .col { display: flex; flex-direction: column; gap: 18px; }

  .climate { display: flex; align-items: center; gap: 18px; }
  .temp-big { font-family: var(--display); font-size: 46px; font-weight: 700; line-height: 1; }
  .temp-big .deg { color: var(--amber); }
  .climate .details { font-family: var(--mono); font-size: 11px; color: var(--muted); display: grid; gap: 4px; }
  .climate .details b { color: var(--text); font-weight: 500; }
  .mode-chip {
    display: inline-block; padding: 3px 10px; border-radius: 999px;
    font-family: var(--mono); font-size: 10px; letter-spacing: 0.1em; text-transform: uppercase;
    border: 1px solid var(--line); color: var(--amber); background: var(--amber-dim);
  }

  .feed { display: flex; flex-direction: column; gap: 0; max-height: 300px; overflow-y: auto; }
  .evt { display: flex; gap: 12px; padding: 9px 2px; border-bottom: 1px solid var(--line); font-size: 12.5px; }
  .evt:last-child { border-bottom: none; }
  .evt .t { font-family: var(--mono); font-size: 10.5px; color: var(--muted); white-space: nowrap; padding-top: 2px; }
  .evt .tag {
    font-family: var(--mono); font-size: 9.5px; letter-spacing: 0.08em; text-transform: uppercase;
    padding: 1px 7px; border-radius: 4px; align-self: flex-start; margin-top: 1px; white-space: nowrap;
  }
  .tag.info { background: var(--line); color: var(--muted); }
  .tag.ok { background: var(--ok-dim); color: var(--ok); }
  .tag.warn { background: var(--amber-dim); color: var(--amber); }
  .tag.err { background: var(--down-dim); color: var(--down); }
  .evt .msg { color: var(--text); line-height: 1.45; }

  .queue-item { padding: 9px 2px; border-bottom: 1px solid var(--line); }
  .queue-item:last-child { border-bottom: none; }
  .q-row { display: flex; justify-content: space-between; font-size: 12.5px; margin-bottom: 6px; gap: 10px; }
  .q-title { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .q-pct { font-family: var(--mono); font-size: 11px; color: var(--muted); flex: none; }
  .q-bar { height: 4px; border-radius: 2px; background: var(--line); overflow: hidden; }
  .q-bar i { display: block; height: 100%; background: var(--amber); border-radius: 2px; transition: width 1s ease; }

  .empty { font-family: var(--mono); font-size: 11.5px; color: var(--muted); padding: 12px 2px; }

  footer {
    padding: 0 28px 26px; font-family: var(--mono); font-size: 10.5px; color: var(--muted);
    display: flex; justify-content: space-between; flex-wrap: wrap; gap: 8px;
  }
  .demo-badge { color: var(--amber); }

  @media (prefers-reduced-motion: reduce) {
    *, *::before, *::after { animation: none !important; transition: none !important; }
  }
  :focus-visible { outline: 2px solid var(--amber); outline-offset: 2px; border-radius: 6px; }

  /* --- tabs (added for Command Center consolidation) --- */
  nav.tabs {
    display: flex; gap: 2px; margin: 18px 28px 0;
    border-bottom: 1px solid var(--line);
  }
  nav.tabs button {
    font-family: var(--display); font-size: 13px; font-weight: 600;
    letter-spacing: 0.06em; text-transform: uppercase;
    background: none; border: none; color: var(--muted);
    padding: 10px 18px; cursor: pointer; border-bottom: 2px solid transparent;
  }
  nav.tabs button.active { color: var(--amber); border-bottom-color: var(--amber); }
  nav.tabs button:hover:not(.active) { color: var(--text); }
  .tabpanel { display: none; }
  .tabpanel.active { display: block; }
  .iframe-wrap { padding: 18px 28px 40px; }
  .iframe-wrap iframe {
    width: 100%; height: calc(100vh - 170px); min-height: 560px;
    border: 1px solid var(--line); border-radius: 14px; background: var(--panel);
  }
</style>
</head>
<body>

<header>
  <div class="brand">
    <div class="brand-mark"><span>M</span></div>
    <div>
      <h1>Mission Control Command Center</h1>
      <div class="subtitle">HOMELAB · ARCHITECTURE · PROJECTS</div>
    </div>
  </div>
  <div class="clock">
    <div class="time" id="clock-time">--:--:--</div>
    <div class="date" id="clock-date">—</div>
  </div>
</header>

<nav class="tabs">
  <button class="active" data-tab="overview" onclick="showTab('overview', this)">Overview</button>
  <button data-tab="architecture" onclick="showTab('architecture', this)">Architecture</button>
  <button data-tab="projects" onclick="showTab('projects', this)">Projects</button>
</nav>

<div id="tab-overview" class="tabpanel active">
<div class="strip" id="strip">
  <div class="cell"><div class="k">Services Online</div><div class="v good" id="s-online">–</div></div>
  <div class="cell"><div class="k">Degraded</div><div class="v" id="s-warn">–</div></div>
  <div class="cell"><div class="k">Offline</div><div class="v" id="s-down">–</div></div>
  <div class="cell"><div class="k">Avg Latency</div><div class="v" id="s-lat">– <span class="unit">ms</span></div></div>
  <div class="cell"><div class="k">Last Poll</div><div class="v" id="s-poll" style="font-size:14px">–</div></div>
</div>

<main>
  <div class="col">
    <section class="panel">
      <div class="panel-head">
        <h2>Host Telemetry</h2>
        <div class="meta" id="host-name">Mac / PlexAI / RYZN9 / Synology</div>
      </div>
      <div class="hosts" id="gauges"></div>
    </section>

    <section class="panel">
      <div class="panel-head">
        <h2>Services</h2>
        <div class="meta" id="svc-count">–</div>
      </div>
      <div class="services" id="services"></div>
    </section>
  </div>

  <div class="col">
    <section class="panel">
      <div class="panel-head">
        <h2>Climate</h2>
        <div class="meta">ecobee</div>
      </div>
      <div class="climate" id="climate"></div>
    </section>

    <section class="panel">
      <div class="panel-head">
        <h2>Download Queue</h2>
        <div class="meta">Radarr / Sonarr</div>
      </div>
      <div id="queue"></div>
    </section>

    <section class="panel">
      <div class="panel-head">
        <h2>Hermes Activity</h2>
        <div class="meta">event feed</div>
      </div>
      <div class="feed" id="feed"></div>
    </section>
  </div>
</main>

<footer>
  <span id="footer-status">Initializing…</span>
  <span>refresh <span id="refresh-secs">15</span>s · <span id="mode-label" class="demo-badge">DEMO MODE</span></span>
</footer>
</div><!-- /tab-overview -->

<div id="tab-architecture" class="tabpanel">
  <div class="iframe-wrap">
    <iframe id="iframe-architecture" title="Hermes Architecture" loading="lazy"></iframe>
  </div>
</div>

<div id="tab-projects" class="tabpanel">
  <div class="iframe-wrap">
    <iframe id="iframe-projects" title="Hermes Open Projects" loading="lazy"></iframe>
  </div>
</div>

<script>
const CONFIG = {
  refreshSeconds: __REFRESH__,
  hostName: "homelab-01",
  architecturePort: "__ARCH_PORT__",
  projectsPort: "__PROJ_PORT__",
};

let serviceStates = [];

const $ = (id) => document.getElementById(id);

function fmtTime(d) {
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

function tickClock() {
  const now = new Date();
  $('clock-time').textContent = now.toLocaleTimeString([], { hour12: false });
  $('clock-date').textContent = now.toLocaleDateString([], { weekday: 'short', year: 'numeric', month: 'short', day: 'numeric' }).toUpperCase();
}

function normalizeServiceStatus(s) {
  if (typeof s?.ok === 'boolean') {
    return s.ok ? 'ok' : 'down';
  }
  if (typeof s?.online === 'boolean') {
    return s.online ? 'ok' : 'down';
  }
  const detail = (s?.detail || '').toLowerCase();
  if (detail.includes('degrade') || detail.includes('warn')) return 'warn';
  return 'warn';
}

function normalizeNumber(value, fallback = null, clamp = false) {
  if (value === null || value === undefined || value === '') return fallback;
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  if (clamp) return Math.max(0, Math.min(100, n));
  return n;
}

function levelClass(level) {
  if (level === 'bad' || level === 'down') return 'warn';
  if (level === 'warn') return 'warn';
  if (level === 'down') return 'bad';
  return '';
}

async function pollServices() {
  let services = [];
  try {
    const resp = await fetch('/api/status?force=1', { cache: 'no-store' });
    if (!resp.ok) throw new Error('status');
    const data = await resp.json();
    services = Array.isArray(data.services) ? data.services : [];
  } catch (e) {
    services = [];
  }

  serviceStates = services.map(s => {
    const status = normalizeServiceStatus(s);
    const latency = normalizeNumber(s.latency_ms, null, false);
    const uptimePct = normalizeNumber(s.uptime_pct, status === 'ok' ? 100 : 0, true);

    return {
      name: s.name || 'Unknown Service',
      cat: s.group || s.kind || 'service',
      url: s.url || '',
      status,
      latency,
      uptimePct,
      source: s.source || 'status',
      detail: s.detail || '',
    };
  });

  renderServices();
  renderStrip();
}

function renderServices() {
  const el = $('services');
  el.innerHTML = '';

  if (!serviceStates.length) {
    el.innerHTML = '<div class="empty">No service data returned.</div>';
    $('svc-count').textContent = '0 monitored';
    return;
  }

  serviceStates.forEach(s => {
    const status = s.status === 'ok' ? 'ok' : s.status === 'warn' ? 'warn' : 'down';
    const cls = status === 'ok' ? '' : status === 'warn' ? 'state-warn' : 'state-down';
    const node = document.createElement(s.url ? 'a' : 'div');
    node.className = `svc ${cls}` + (s.url ? ' link' : '');
    if (s.url) { node.href = s.url; node.target = '_blank'; node.rel = 'noopener'; }
    node.innerHTML = `
      <div class="svc-top">
        <div>
          <div class="svc-name">${s.name}</div>
          <div class="svc-cat">${s.cat}</div>
        </div>
        <div class="dot ${status}"></div>
      </div>
      <div class="svc-stats">
        <span>lat <b>${s.latency == null ? '—' : s.latency + 'ms'}</b></span>
        <span>up <b>${s.uptimePct.toFixed(2)}%</b></span>
      </div>
      <div class="svc-bar"><i style="width:${status === 'down' ? 0 : Math.max(8, s.uptimePct)}%"></i></div>
    `;
    el.appendChild(node);
  });

  $('svc-count').textContent = `${serviceStates.length} monitored`;
}

function renderStrip() {
  const ok = serviceStates.filter(s => s.status === 'ok').length;
  const warn = serviceStates.filter(s => s.status === 'warn').length;
  const down = serviceStates.filter(s => s.status === 'down').length;
  const lats = serviceStates
    .map(s => normalizeNumber(s.latency, null, false))
    .filter(v => v !== null && Number.isFinite(v));
  const avg = lats.length ? Math.round(lats.reduce((a, b) => a + b, 0) / lats.length) : null;

  $('s-online').textContent = `${ok}/${serviceStates.length}`;
  $('s-warn').textContent = warn;
  $('s-warn').className = 'v' + (warn ? ' warn' : '');
  $('s-down').textContent = down;
  $('s-down').className = 'v' + (down ? ' bad' : '');
  $('s-lat').innerHTML = avg == null ? '–' : `${avg} <span class="unit">ms</span>`;
  $('s-poll').textContent = fmtTime(new Date());
  $('footer-status').textContent =
    down ? `⚠ ${down} service${down > 1 ? 's' : ''} offline` :
    warn ? `${warn} service${warn > 1 ? 's' : ''} degraded` :
    'All systems nominal';
}

function hostClassFromPct(pct) {
  if (pct >= 90) return 'bad';
  if (pct >= 72) return 'warn';
  return '';
}

function metricText(value, unit = '%') {
  const n = normalizeNumber(value, null, false);
  return n === null ? 'No telemetry' : `${Math.round(n)}${unit}`;
}

function renderGauges(hosts) {
  const list = Array.isArray(hosts) ? hosts : [];
  $('host-name').textContent = `${list.length} hosts`;
  $('gauges').innerHTML = list.length ? list.map(h => `
    <div class="host-card">
      <div class="host-title"><span>${h.name || h.host || 'Host'}</span><div class="dot ${h.online ? 'ok' : 'down'}"></div></div>
      <div class="host-row"><span>CPU</span><b>${metricText(h.cpu_percent)}</b></div>
      <div class="host-row"><span>RAM</span><b>${metricText(h.ram_percent)}${h.ram_total_gb ? ` / ${h.ram_total_gb}GB` : ''}</b></div>
      <div class="host-row"><span>GPU</span><b>${metricText(h.gpu_percent)}${h.gpu_name ? ` · ${h.gpu_name}` : ''}</b></div>
      <div class="host-row"><span>Disk</span><b>${metricText(h.disk_percent)}${h.disk_total_gb ? ` / ${h.disk_total_gb}GB` : ''}</b></div>
    </div>`).join('') : '<div class="empty">No host telemetry returned.</div>';
}

async function pollHost() {
  try {
    const hostResp = await fetch('/api/hosts', { cache: 'no-store' });
    if (!hostResp.ok) throw new Error('hosts');
    const h = await hostResp.json();
    renderGauges(Array.isArray(h.hosts) ? h.hosts : []);
  } catch (e) {
    renderGauges([]);
  }
}

function climateUnavailable() {
  return {
    current: null,
    target: null,
    humidity: null,
    mode: 'unavailable',
    hvacRunning: false,
    status: 'unavailable'
  };
}

async function pollClimate() {
  let c = climateUnavailable();

  try {
    const climateResp = await fetch('/api/climate', { cache: 'no-store' });
    if (climateResp.ok) {
      const payload = await climateResp.json();
      c = {
        current: normalizeNumber(payload.current, null, false),
        target: normalizeNumber(payload.target, null, false),
        humidity: normalizeNumber(payload.humidity, null, false),
        mode: typeof payload.mode === 'string' ? payload.mode : 'off',
        hvacRunning: Boolean(payload.hvacRunning),
        status: payload.status || 'ok',
      };
    }
  } catch (e) {
    c = climateUnavailable();
  }

  if (c.current == null) {
    $('climate').innerHTML = `
      <div class="temp-big">—<span class="deg">°</span></div>
      <div class="details">
        <span>target <b>—</b> · humidity <b>—</b></span>
        <span>hvac <b>n/a</b></span>
        <span class="mode-chip">${c.status}</span>
      </div>`;
    return;
  }

  $('climate').innerHTML = `
    <div class="temp-big">${c.current.toFixed(1)}<span class="deg">°</span></div>
    <div class="details">
      <span>target <b>${c.target == null ? '—' : c.target}°</b> · humidity <b>${c.humidity == null ? '—' : Math.round(c.humidity)}%</b></span>
      <span>hvac <b>${c.hvacRunning ? 'running' : 'idle'}</b></span>
      <span class="mode-chip">${c.mode}</span>
    </div>`;
}

async function pollQueue() {
  let q = [];
  try {
    const queueResp = await fetch('/api/queue', { cache: 'no-store' });
    if (queueResp.ok) {
      const payload = await queueResp.json();
      q = Array.isArray(payload) ? payload : (Array.isArray(payload?.items) ? payload.items : []);
    }
  } catch (e) {
    q = [];
  }

  $('queue').innerHTML = q.length
    ? q.map(i => {
        const progress = Math.max(0, Math.min(100, normalizeNumber(i.progress, 0, true)));
        return `
          <div class="queue-item">
            <div class="q-row">
              <span class="q-title">${i.title || 'Unknown item'}</span>
              <span class="q-pct">${i.source || 'queue'} · ${Math.round(progress)}% · ${i.eta || '—'}</span>
            </div>
            <div class="q-bar"><i style="width:${progress}%"></i></div>
          </div>`;
      }).join('')
    : '<div class="empty">Queue clear — nothing downloading.</div>';
}

async function pollEvents() {
  let evts = [];

  try {
    const eventsResp = await fetch('/api/events', { cache: 'no-store' });
    if (eventsResp.ok) {
      const payload = await eventsResp.json();
      evts = Array.isArray(payload) ? payload : [];
    }
  } catch (e) {
    evts = [];
  }

  $('feed').innerHTML = evts.length
    ? evts.map(e => {
        const lv = String(e?.level || '').toLowerCase();
        const level = (lv === 'ok' || lv === 'warn' || lv === 'err') ? lv : 'info';
        const rawTime = e?.time;
        let dt = new Date(rawTime || 0);
        if (Number.isFinite(rawTime) && rawTime > 0 && rawTime < 1e15) {
          dt = new Date(rawTime * 1000);
        }
        const tagText = level === 'err' ? 'err' : level;

        return `<div class="evt"><span class="t">${fmtTime(dt)}</span><span class="tag ${tagText}">${tagText}</span><span class="msg">${e?.msg || ''}</span></div>`;
      }).join('')
    : '<div class="empty">No events yet.</div>';
}

const usingRealData = true;
if (usingRealData) {
  $('mode-label').textContent = 'LIVE';
  $('mode-label').classList.remove('demo-badge');
}

$('refresh-secs').textContent = CONFIG.refreshSeconds;

function refreshAll() {
  pollServices();
  pollHost();
  pollClimate();
  pollQueue();
  pollEvents();
}

tickClock();
setInterval(tickClock, 1000);
refreshAll();
setInterval(refreshAll, CONFIG.refreshSeconds * 1000);

/* --- tab switching (added for Command Center consolidation) ---
   Overview keeps polling in the background on its own interval above,
   whichever tab is active. Architecture/Projects iframes are lazy-loaded
   on first visit so we don't load all three sites at once. */
function iframeUrlFor(tab) {
  if (tab === 'architecture') return '/architecture-index.html';
  const host = window.location.hostname || 'localhost';
  return `${window.location.protocol}//${host}:${CONFIG.projectsPort}/`;
}

function showTab(tab, btn) {
  document.querySelectorAll('.tabpanel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('nav.tabs button').forEach(b => b.classList.remove('active'));
  $(`tab-${tab}`).classList.add('active');
  btn.classList.add('active');

  if (tab === 'architecture' || tab === 'projects') {
    const frame = $(`iframe-${tab}`);
    if (!frame.src) frame.src = iframeUrlFor(tab);
  }
}
</script>
</body>
</html>
"""
if __name__ == "__main__":
    ensure_files()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))

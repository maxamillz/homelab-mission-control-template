import importlib.util
import os
from pathlib import Path


def load_app(tmp_path, require_auth="true", token="test-token"):
    os.environ["HERMES_CONFIG"] = str(tmp_path / "missing-hermes.yaml")
    os.environ["DASHBOARD_DATA_DIR"] = str(tmp_path)
    os.environ["DASHBOARD_DATA_FILE"] = str(tmp_path / "dashboard-items.json")
    os.environ["DISCOVERY_FILE"] = str(tmp_path / "discovered-sites.json")
    os.environ["DASHBOARD_REQUIRE_AUTH"] = require_auth
    os.environ["DASHBOARD_ADMIN_TOKEN"] = token
    os.environ["CONTROL_ACTIONS_ENABLED"] = "false"
    os.environ["SCAN_ENABLED"] = "false"
    spec = importlib.util.spec_from_file_location("mc_app_under_test", Path(__file__).parents[1] / "app" / "app.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.app.test_client()


def test_health_and_status(tmp_path):
    client = load_app(tmp_path)
    assert client.get("/health").status_code == 200
    rv = client.get("/api/status?force=1")
    assert rv.status_code == 200
    assert "services" in rv.get_json()


def test_mutating_api_requires_token(tmp_path):
    client = load_app(tmp_path)
    assert client.post("/api/items", json={"name": "Nope"}).status_code == 401
    rv = client.post(
        "/api/items",
        json={"name": "OK", "url": "http://example.local/"},
        headers={"Authorization": "Bearer test-token"},
    )
    assert rv.status_code == 200


def test_control_and_scan_disabled_by_default(tmp_path):
    client = load_app(tmp_path)
    assert client.get("/api/scan").status_code == 403
    rv = client.post(
        "/api/fix",
        json={"name": "x"},
        headers={"Authorization": "Bearer test-token"},
    )
    assert rv.status_code == 200
    assert rv.get_json()["status"] == "error"

"""Smoke check for the attached UI's HTTP write guard, without a datastore."""
import os

os.environ["BSIMVIS_READONLY"] = "1"

from bsimvis.app import create_app  # noqa: E402
from bsimvis.app.services.config_service import config_service  # noqa: E402

# Sign-in off whatever the local bsimvis_config.toml says: only the write guard is under test.
config_service._config.pop("auth", None)

app = create_app()


@app.before_request
def stop_before_dispatch():
    return "allowed", 200


H = {"Origin": "http://localhost"}

with app.test_client() as client:
    for path in ("/api/tags/add", "/api/scan/abc/commit"):
        assert client.post(path, headers=H).status_code == 403, path
    for method in ("put", "patch", "delete"):
        assert getattr(client, method)("/api/tags/add", headers=H).status_code == 403, method
    for path in ("/api/scan", "/api/yara/test", "/api/bin_sim/nway/columns", "/api/bin_sim/nway/column_axes", "/api/nway/function/set"):
        assert client.post(path, headers=H).status_code == 200, path
    assert client.get("/api/").status_code == 200

print("read-only guard: PASS")

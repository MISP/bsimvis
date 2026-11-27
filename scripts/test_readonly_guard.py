"""Smoke check for the attached UI's HTTP write guard, without a datastore."""
import os

os.environ["BSIMVIS_READONLY"] = "1"

from bsimvis.app import create_app  # noqa: E402

app = create_app()


@app.before_request
def stop_before_dispatch():
    return "allowed", 200


with app.test_client() as client:
    for path in ("/api/tags/add", "/api/scan/abc/commit"):
        assert client.post(path).status_code == 403, path
    for method in ("put", "patch", "delete"):
        assert getattr(client, method)("/api/tags/add").status_code == 403, method
    for path in ("/api/scan", "/api/yara/test", "/api/bin_sim/nway/columns", "/api/bin_sim/nway/column_axes", "/api/nway/function/set"):
        assert client.post(path).status_code == 200, path
    assert client.get("/api/").status_code == 200

print("read-only guard: PASS")

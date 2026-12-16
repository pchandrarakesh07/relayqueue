"""Run against a separate, idle local server."""
import json
import time
import uuid
from urllib.error import HTTPError
from urllib.request import urlopen


def post(path, **args):
    with urlopen("http://127.0.0.1:8080/" + path, json.dumps(args).encode(), timeout=5) as r:
        return json.load(r)


key = str(uuid.uuid4())
job = post("jobs", key=key, payload={"report": "weekly"})
assert post("jobs", key=key, payload={"report": "weekly"}) == job
first = post("claim", seconds=1)
assert first["id"] == job["id"], "Use an idle queue"
time.sleep(1.1)
second = post("claim")
assert second["id"] == first["id"] and second["attempt"] == 2
try:
    post("finish", id=first["id"], token=first["token"], success=True)
except HTTPError as err:
    assert err.code == 409
    print("Worker A rejected after lease expiry (409)")
else:
    raise AssertionError("stale worker committed")
print("Worker B", post("finish", id=second["id"], token=second["token"], success=True))

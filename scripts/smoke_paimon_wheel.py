"""Smoke-test Paimon's installed wheel without connecting to QQ or a provider."""

import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import apscheduler
import botpy

from nanobot.build_info import COMMIT
from nanobot.webui.build import inspect_webui_bundle

LOOPBACK = "http://127.0.0.1:18766"
SECRET = "local-ci-smoke-only-not-a-credential"


def request(path: str, password: str = "") -> tuple[int, bytes]:
    headers = {"Authorization": f"Bearer {password}"} if password else {}
    try:
        with urlopen(Request(LOOPBACK + path, headers=headers), timeout=3) as response:
            return response.status, response.read()
    except HTTPError as exc:
        return exc.code, exc.read()


def main() -> None:
    assert apscheduler.__version__ == "3.11.3"
    assert hasattr(botpy, "Client")
    assert COMMIT == sys.argv[1], f"Wrong installed source revision: {COMMIT}"
    bundle = inspect_webui_bundle()
    assert bundle.dist_available and not bundle.source_available
    with tempfile.TemporaryDirectory(prefix="paimon-wheel-smoke-") as tmp:
        root = Path(tmp)
        config = root / "config.json"
        config.write_text(json.dumps({
            "agents": {"defaults": {"provider": "custom", "model": "smoke-model"}},
            "providers": {"custom": {"apiKey": "unused", "apiBase": "http://127.0.0.1:9/v1"}},
            "gateway": {"host": "127.0.0.1", "port": 18792, "heartbeat": {"enabled": False}},
            "channels": {"websocket": {
                "enabled": True, "host": "127.0.0.1", "port": 18766,
                "websocketRequiresToken": True, "tokenIssueSecret": SECRET,
            }},
        }), encoding="utf-8")
        cli = Path(sys.executable).parent / "nanobot"
        with (root / "gateway.log").open("w+", encoding="utf-8") as log:
            process = subprocess.Popen([
                str(cli), "gateway", "--foreground", "--config", str(config),
                "--workspace", str(root / "workspace"),
            ], cwd=root, env={**os.environ, "HOME": tmp}, stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 40
                while process.poll() is None and time.monotonic() < deadline:
                    try:
                        code, html = request("/")
                        if code == 200:
                            break
                    except (URLError, TimeoutError):
                        pass
                    time.sleep(0.5)
                else:
                    raise RuntimeError("Installed wheel did not serve the WebUI homepage")
                assert html == (bundle.dist_dir / "index.html").read_bytes()
                script = re.search(rb'src="(/assets/[^"]+\.js)"', html)
                assert script and request(script[1].decode())[0] == 200
                assert request("/webui/bootstrap", "incorrect")[0] == 401
                code, body = request("/webui/bootstrap", SECRET)
                assert code == 200 and json.loads(body)["token"]
            except Exception:
                log.seek(0)
                print(log.read(), file=sys.stderr)
                raise
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
    print("Installed wheel served WebUI, JS, and authenticated bootstrap")


if __name__ == "__main__":
    main()

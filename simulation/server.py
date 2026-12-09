"""Setup server simulator lokal: execute/read menyerupai SSH/SFTP.

BUKAN SSH sungguhan. HTTP privat hanya adapter simulasi supaya PoC tidak memerlukan
SSH daemon, credential, cloud, atau framework bisnis eksternal.
"""
import argparse
import json
import logging
import os
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from scripts.check_protocol import result_path

LOG = logging.getLogger(__name__)


def dispatch(action, payload, root):
    if action == "read_result":
        path = result_path(root, payload["prepared"])
        if path.stat().st_size > 65536:
            raise ValueError("Checker JSON too large")
        return {"raw_json": path.read_text(encoding="utf-8")}
    environment = {**os.environ, "POC_SERVER_ROOT": str(root)}
    if action == "run_checker":
        command = [sys.executable, "-m", "scripts.server_checker",
                   "--prepared-json", json.dumps(payload["prepared"])]
        input_text = None
    elif action in ("transform", "save_to_l1", "cleanup"):
        command = [sys.executable, "-m", "scripts.server_worker", action]
        input_text = json.dumps(payload)
    else:
        raise ValueError("Unsupported remote action")
    # Analog di SSH: client.exec_command(command). Checker benar-benar proses lain.
    completed = subprocess.run(command, input=input_text, capture_output=True,
                               text=True, timeout=120, env=environment)
    if completed.stderr:
        LOG.info("Remote process logs:\n%s", completed.stderr)
    if completed.returncode != 0:
        raise RuntimeError(f"Remote command exit={completed.returncode}: {completed.stderr[-8000:]}")
    return json.loads(completed.stdout) if completed.stdout.strip() else {"exit_code": 0}


def make_server(host, port, root):
    class Handler(BaseHTTPRequestHandler):
        def reply(self, code, body):
            raw = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            self.reply(200 if self.path == "/health" else 404, {"status": "ok"})

        def do_POST(self):
            try:
                if self.path != "/command":
                    raise ValueError("Unknown endpoint")
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 131072:
                    raise ValueError("Invalid request size")
                request = json.loads(self.rfile.read(size))
                result = dispatch(request["action"], request["payload"], root)
                self.reply(200, {"result": result})
            except Exception as error:
                LOG.exception("Simulated remote command failed")
                self.reply(500, {"error": str(error), "error_type": type(error).__name__})

    return ThreadingHTTPServer((host, port), Handler)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8090)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    root = Path(os.environ.get("POC_SERVER_ROOT", Path(__file__).resolve().parents[1])).resolve()
    server = make_server(args.host, args.port, root)
    LOG.info("Checker server simulator listening at %s:%s root=%s", args.host, args.port, root)
    server.serve_forever()


if __name__ == "__main__":
    main()

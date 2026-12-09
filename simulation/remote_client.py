"""Adapter simulasi SSH untuk PoC. Bukan implementasi koneksi produksi."""
import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen


class RemoteClient:
    def __init__(self, url=None):
        self.url = (url or os.environ.get("CHECKER_SERVER_URL", "http://127.0.0.1:8090")).rstrip("/")

    def command(self, action, payload):
        # SIMULASI SSH: kirim command ke container server melalui HTTP privat.
        # Produksi: ganti adapter ini dengan SSHHook.exec_ssh_client_command
        # untuk execute dan SFTP/cat untuk read_result. Kontrak JSON tetap sama.
        request = Request(f"{self.url}/command", method="POST",
                          data=json.dumps({"action": action, "payload": payload}).encode(),
                          headers={"Content-Type": "application/json"})
        try:
            with urlopen(request, timeout=150) as response:
                return json.load(response)["result"]
        except HTTPError as error:
            detail = error.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Remote {action} failed: {detail}") from error

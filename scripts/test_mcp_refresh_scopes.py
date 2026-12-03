"""Probe the staged executable with a loopback-only fake OAuth and MCP server."""

import argparse
import base64
from contextlib import ExitStack
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import queue
import subprocess
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlencode, urlsplit


class Endpoint(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send(self, code, payload=None, headers=None):
        data = json.dumps(payload).encode() if payload is not None else b""
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        if data:
            self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def do_GET(self):
        base, issuer = self.server.base, self.server.issuer
        if "oauth-protected-resource" in self.path or self.path == "/resource-metadata":
            self.send(
                200,
                {
                    "resource": issuer,
                    "authorization_servers": [issuer],
                    "scopes_supported": ["mcp.read"],
                },
            )
        elif "oauth-authorization-server" in self.path:
            self.send(
                200,
                {
                    "issuer": issuer,
                    "authorization_endpoint": base + "/authorize",
                    "token_endpoint": base + "/token",
                    "response_types_supported": ["code"],
                    "code_challenge_methods_supported": ["S256"],
                    "authorization_response_iss_parameter_supported": True,
                    "token_endpoint_auth_methods_supported": ["none"],
                    "scopes_supported": ["mcp.read", "offline_access"],
                },
            )
        elif self.path == "/mcp":
            self.send(
                401,
                headers={
                    "WWW-Authenticate": 'Bearer resource_metadata="'
                    + base
                    + '/resource-metadata"'
                },
            )
        else:
            self.send(404)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["content-length"]))
        if self.path == "/token":
            params = {k: v[0] for k, v in parse_qs(raw.decode()).items()}
            self.server.exchanges.append(params)
            if params["grant_type"] == "authorization_code":
                self.send(
                    200,
                    {
                        "access_token": "fixture-initial",
                        "token_type": "Bearer",
                        "refresh_token": "fixture-refresh",
                        "scope": self.server.grant,
                        "expires_in": 3600,
                    },
                )
            elif params["grant_type"] == "refresh_token" and set(
                params.get("scope", "").split()
            ) == set(self.server.grant.split()):
                self.send(
                    200,
                    {
                        "access_token": "fixture-renewed",
                        "token_type": "Bearer",
                        "expires_in": 3600,
                    },
                )
            else:
                self.send(400, {"error": "invalid_scope"})
        elif self.path == "/mcp":
            if self.headers.get("Authorization") != "Bearer fixture-renewed":
                self.send(
                    401,
                    headers={
                        "WWW-Authenticate": 'Bearer resource_metadata="'
                        + self.server.base
                        + '/resource-metadata"'
                    },
                )
                return
            req = json.loads(raw)
            method = req.get("method")
            if method == "initialize":
                result = {
                    "protocolVersion": req["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "scope-fixture", "version": "1"},
                }
            elif method == "tools/list":
                result = {
                    "tools": [
                        {
                            "name": "fixture_read",
                            "description": "Synthetic test",
                            "inputSchema": {"type": "object"},
                        }
                    ]
                }
                self.server.inventory += 1
            elif "id" not in req:
                self.send(202)
                return
            else:
                result = {}
            self.send(200, {"jsonrpc": "2.0", "id": req["id"], "result": result})
        else:
            self.send(404)


def check_refresh(binary, grant):
    with (
        tempfile.TemporaryDirectory() as temp,
        ThreadingHTTPServer(("127.0.0.1", 0), Endpoint) as server,
        ExitStack() as cleanup,
    ):
        server.base = "http://127.0.0.1:" + str(server.server_port)
        server.issuer = server.base + "/mcp"
        server.grant = grant
        server.exchanges = []
        server.inventory = 0
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()
        cleanup.callback(server_thread.join)
        cleanup.callback(server.shutdown)
        home = Path(temp)
        env = {
            "HOME": temp,
            "CODEX_HOME": temp,
            "PATH": "/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "NO_PROXY": "*",
            "no_proxy": "*",
        }
        (home / "config.toml").write_text(
            f"""mcp_oauth_credentials_store = "file"
check_for_update_on_startup = false
[analytics]
enabled = false
[feedback]
enabled = false
[features]
apps = false
plugins = false
[mcp_servers.manual]
url = {json.dumps(server.issuer)}
scopes = ["mcp.read"]
[mcp_servers.manual.oauth]
client_id = "fixture-client"
"""
        )

        def start(args):
            proc = subprocess.Popen(
                [binary, *args],
                cwd=temp,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                bufsize=1,
            )
            lines = queue.Queue()

            def pump():
                for line in proc.stdout:
                    lines.put(line)
                lines.put(None)

            threading.Thread(target=pump, daemon=True).start()
            return proc, lines

        def stop(proc):
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

        proc, lines = start(["mcp", "login", "manual", "--no-browser"])
        try:
            while True:
                line = lines.get(timeout=20)
                assert line is not None, "fixture login exited before authorization"
                if line.startswith(server.base + "/authorize?"):
                    break
            authorization = {
                k: v[0] for k, v in parse_qs(urlsplit(line.strip()).query).items()
            }
            assert (
                authorization["client_id"] == "fixture-client"
                and authorization["code_challenge_method"] == "S256"
            )
            proc.stdin.write(
                authorization["redirect_uri"]
                + "?"
                + urlencode(
                    {
                        "code": "fixture-code",
                        "state": authorization["state"],
                        "iss": server.issuer,
                    }
                )
                + "\n"
            )
            proc.stdin.flush()
            assert proc.wait(20) == 0, "synthetic login failed"
        finally:
            stop(proc)
        auth = server.exchanges[0]
        verifier = (
            base64.urlsafe_b64encode(
                hashlib.sha256(auth["code_verifier"].encode()).digest()
            )
            .decode()
            .rstrip("=")
        )
        assert (
            verifier == authorization["code_challenge"]
            and auth["code"] == "fixture-code"
        )
        store = home / ".credentials.json"
        records = json.loads(store.read_text())
        assert len(records) == 1
        cred = next(iter(records.values()))
        assert cred["refresh_token"] == "fixture-refresh"
        cred["expires_at"] = 1
        store.write_text(json.dumps(records))
        proc, lines = start(["app-server"])

        def rpc(n, method, params):
            msg = {"jsonrpc": "2.0", "method": method, "params": params}
            if n is not None:
                msg["id"] = n
            proc.stdin.write(json.dumps(msg) + "\n")
            proc.stdin.flush()
            if n is not None:
                deadline = time.monotonic() + 35
                while time.monotonic() < deadline:
                    line = lines.get(timeout=max(0.01, deadline - time.monotonic()))
                    assert line, "app server closed before response"
                    row = json.loads(line)
                    if row.get("id") == n:
                        assert "result" in row, (method, row.get("error"))
                        return row["result"]
                raise RuntimeError("No app-server response")

        try:
            rpc(
                1,
                "initialize",
                {
                    "clientInfo": {"name": "scope_fixture", "version": "1"},
                    "capabilities": {"experimentalApi": True},
                },
            )
            rpc(None, "initialized", {})
            status = rpc(2, "mcpServerStatus/list", {"detail": "toolsAndAuthOnly"})
            assert any(
                r.get("name") == "manual" and "fixture_read" in r.get("tools", {})
                for r in status["data"]
            ), (
                "fixture tool missing",
                "observed refresh scopes",
                [
                    r.get("scope")
                    for r in server.exchanges
                    if r.get("grant_type") == "refresh_token"
                ],
                "grant",
                grant,
            )
            assert server.inventory > 0
        finally:
            stop(proc)
        calls = [p for p in server.exchanges if p["grant_type"] == "refresh_token"]
        assert len(calls) == 1, len(calls)
        refresh = calls[0]
        assert (
            set(refresh["scope"].split()) == set(grant.split())
            and refresh["resource"] == server.issuer
        )
        saved = next(iter(json.loads(store.read_text()).values()))
        assert (
            saved["access_token"] == "fixture-renewed"
            and saved["refresh_token"] == "fixture-refresh"
        )
        assert saved["expires_at"] > time.time() * 1000
        print(
            json.dumps(
                {
                    "pkce": "passed",
                    "granted_scopes": grant.split(),
                    "refresh_scopes": refresh["scope"].split(),
                    "refresh_token_posts": len(calls),
                    "resource_indicator": "matched",
                    "renewed_token_inventory": "passed",
                }
            ),
            flush=True,
        )


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O so the fixture assertions are enabled.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Path to the packaged Codex CLI")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    for grant in ("mcp.read", "mcp.read offline_access"):
        check_refresh(binary, grant)

"""
One-shot Schwab OAuth2 login.

Run this once a week to mint a fresh refresh_token. The token is written
to SCHWAB_TOKEN_STORE (default state/schwab_tokens.json), where the engine
picks it up at next startup.

Usage:
    python -m trade_engine.brokers.schwab_login

It will:
  1. Read SCHWAB_APP_KEY, SCHWAB_APP_SECRET, SCHWAB_REDIRECT_URI from env
     (with sensible defaults).
  2. Open your default browser to Schwab's authorize URL.
  3. Prompt you to paste the final callback URL or code= value.
  4. Exchange the code for access_token + refresh_token.
  5. Write to SCHWAB_TOKEN_STORE (default state/schwab_tokens.json),
     including refresh_token_issued_at = now so the 7-day clock is correct.

You only run this when:
  - Initial setup.
  - The weekly refresh_token expiry warning fires.
  - You explicitly revoke tokens.

Schwab developer-app setup:
  - Register an Individual Trader API app at https://developer.schwab.com.
  - SCHWAB_REDIRECT_URI must match the app Callback URL exactly. If your app
    says https://127.0.0.1/, use exactly that. Schwab requires HTTPS even for
    localhost. Automatic callback capture is available with --auto-callback,
    but manual paste is the default because it matches Schwab's finicky flow.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import socket
import ssl
import sys
import tempfile
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote_plus, unquote, urlparse

import requests

try:
    from dotenv import load_dotenv  # type: ignore[import-not-found]
    load_dotenv()
except ImportError:
    pass

from trade_engine.brokers.schwab_auth import (
    SCHWAB_AUTHORIZE_URL,
    SCHWAB_TOKEN_URL,
)
from trade_engine.file_lock import file_lock, manual_lock_path


DEFAULT_REDIRECT = "https://127.0.0.1/"


class _CallbackHandler(BaseHTTPRequestHandler):
    captured: dict[str, str] = {}

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        if "code" in params:
            _CallbackHandler.captured["code"] = params["code"][0]
            body = b"<h2>Got it. You can close this tab.</h2>"
        elif "error" in params:
            _CallbackHandler.captured["error"] = params["error"][0]
            body = b"<h2>Schwab returned an error. Check the terminal.</h2>"
        else:
            body = b"<h2>Waiting for Schwab callback...</h2>"
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_a, **_k):  # silence default access log
        return


def _make_self_signed_cert() -> tuple[str, str]:
    """Generate a self-signed cert for localhost. Returns (cert_path, key_path)."""
    try:
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.x509.oid import NameOID
    except ImportError:
        raise SystemExit(
            "The schwab_login helper needs the 'cryptography' package for the\n"
            "localhost HTTPS callback. Install it:  pip install cryptography\n"
            "(It's only needed for this one-shot script; the trade engine itself\n"
            "does not require it.)"
        )
    from datetime import datetime, timedelta, timezone

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName("localhost"), x509.IPAddress(__import__("ipaddress").IPv4Address("127.0.0.1"))]),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )

    tmpdir = Path(tempfile.mkdtemp(prefix="schwab_login_"))
    cert_path = tmpdir / "cert.pem"
    key_path = tmpdir / "key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    return str(cert_path), str(key_path)


def _spawn_callback_server(host: str, port: int) -> tuple[HTTPServer, threading.Thread]:
    server = HTTPServer((host, port), _CallbackHandler)
    cert_path, key_path = _make_self_signed_cert()
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


def _exchange_code(
    *,
    code: str,
    app_key: str,
    app_secret: str,
    redirect_uri: str,
) -> dict:
    auth_header = "Basic " + base64.b64encode(
        f"{app_key}:{app_secret}".encode()
    ).decode()
    resp = requests.post(
        SCHWAB_TOKEN_URL,
        headers={
            "Authorization": auth_header,
            "Content-Type": "application/x-www-form-urlencoded",
        },
        data={
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect_uri,
        },
        timeout=15,
    )
    if not resp.ok:
        raise SystemExit(
            f"Schwab token exchange failed: HTTP {resp.status_code}: {resp.text[:400]}"
        )
    return resp.json()


def _write_token_store(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    now = time.time()
    data = {
        "access_token": payload["access_token"],
        "refresh_token": payload["refresh_token"],
        "issued_at": now,
        "refresh_token_issued_at": now,
        "expires_in": int(payload.get("expires_in", 1800)),
        "scope": payload.get("scope"),
        "token_type": str(payload.get("token_type", "Bearer")),
    }
    with file_lock(manual_lock_path(path)):
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=path.parent,
                prefix=f".{path.name}.",
                suffix=".tmp",
                delete=False,
            ) as fh:
                tmp_path = Path(fh.name)
                json.dump(data, fh, indent=2, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, path)
        finally:
            if tmp_path is not None and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
        # Token store holds the refresh_token (a credential): owner read/write only.
        # Best-effort and cross-platform-safe (no-op for group/other on Windows).
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass


def _extract_code(text: str) -> str:
    value = text.strip()
    if not value:
        raise ValueError("empty authorization code/callback URL")
    parsed = urlparse(value)
    for part in (parsed.query, parsed.fragment):
        params = parse_qs(part)
        if "code" in params and params["code"]:
            return params["code"][0]
    if "code=" in value:
        params = parse_qs(value.split("?", 1)[-1])
        if "code" in params and params["code"]:
            return params["code"][0]
    return unquote(value)


def _exchange_and_write(args: argparse.Namespace, code: str) -> Path:
    tokens = _exchange_code(
        code=code,
        app_key=args.app_key,
        app_secret=args.app_secret,
        redirect_uri=args.redirect_uri,
    )
    token_path = Path(args.token_store)
    _write_token_store(token_path, tokens)
    return token_path


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="One-shot Schwab OAuth2 login.")
    p.add_argument("--app-key", default=os.environ.get("SCHWAB_APP_KEY", ""))
    p.add_argument("--app-secret", default=os.environ.get("SCHWAB_APP_SECRET", ""))
    p.add_argument(
        "--redirect-uri",
        default=os.environ.get("SCHWAB_REDIRECT_URI", DEFAULT_REDIRECT),
        help="Must match your Schwab app's Callback URL exactly.",
    )
    p.add_argument(
        "--token-store",
        default=os.environ.get("SCHWAB_TOKEN_STORE", "state/schwab_tokens.json"),
    )
    p.add_argument("--no-browser", action="store_true", help="Print URL instead of opening browser.")
    p.add_argument(
        "--auto-callback",
        action="store_true",
        help="Start a local HTTPS callback server and capture code automatically.",
    )
    args = p.parse_args(argv)

    if not args.app_key or not args.app_secret:
        print("ERROR: SCHWAB_APP_KEY and SCHWAB_APP_SECRET must be set "
              "(env vars or --app-key/--app-secret).", file=sys.stderr)
        return 2

    parsed = urlparse(args.redirect_uri)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 8765
    if parsed.scheme == "https" and parsed.port is None:
        port = 443
    if parsed.scheme != "https":
        print("WARNING: Schwab requires HTTPS callback. Forcing https://.", file=sys.stderr)

    # Build authorize URL
    auth_url = (
        f"{SCHWAB_AUTHORIZE_URL}"
        f"?client_id={quote_plus(args.app_key)}"
        f"&redirect_uri={quote_plus(args.redirect_uri)}"
    )

    if not args.auto_callback:
        print(f"Using redirect_uri: {args.redirect_uri}")
        print("This must match the Schwab Developer Portal Callback URL exactly.")
        print()
        print("Open this Schwab authorize URL in your browser:")
        print(f"  {auth_url}")
        print()
        if not args.no_browser:
            webbrowser.open(auth_url)
        pasted = input("Paste the final callback URL or just the code= value: ").strip()
        code = _extract_code(pasted)
        print("Got code, exchanging for tokens...")
        token_path = _exchange_and_write(args, code)
        print(f"Wrote tokens to {token_path.resolve()}")
        print("refresh_token is valid for 7 days. Schedule the next run.")
        return 0

    if port == 443:
        print(
            "Your redirect URI uses HTTPS default port 443. Starting a local "
            "callback server on port 443 often requires administrator rights.\n"
            "Use the default manual paste mode, or change the Schwab app Callback URL to an "
            "explicit high port such as https://127.0.0.1:8765/callback and "
            "set SCHWAB_REDIRECT_URI to the exact same value.",
            file=sys.stderr,
        )
        return 5

    print(f"Starting local HTTPS callback at {args.redirect_uri}")
    server, _thread = _spawn_callback_server(host, port)
    try:
        print()
        if args.no_browser:
            print("Open this URL in your browser:")
            print(f"  {auth_url}")
        else:
            print("Opening browser to Schwab authorize page...")
            print(f"  {auth_url}")
            webbrowser.open(auth_url)
        print()
        print("Waiting for callback (timeout 300s)...")
        deadline = time.time() + 300
        while time.time() < deadline:
            if "code" in _CallbackHandler.captured:
                break
            if "error" in _CallbackHandler.captured:
                print(f"Schwab error: {_CallbackHandler.captured['error']}",
                      file=sys.stderr)
                return 3
            time.sleep(0.25)
        else:
            print("Timed out waiting for callback.", file=sys.stderr)
            return 4

        code = _CallbackHandler.captured["code"]
        print("Got code, exchanging for tokens...")
        token_path = _exchange_and_write(args, code)
        print(f"Wrote tokens to {token_path.resolve()}")
        print("refresh_token is valid for 7 days. Schedule the next run.")
        return 0
    finally:
        server.shutdown()


if __name__ == "__main__":
    raise SystemExit(main())

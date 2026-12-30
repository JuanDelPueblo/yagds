"""OAuth 2.0 (installed-app loopback flow with PKCE), service accounts and
the access-token lifecycle.

Tokens are stored in the account record in settings.db, which yagds keeps
at mode 0600 inside a 0700 config directory (see config.ensure_private_*).

Every request goes through config.guard_url, so with YAGDS_TEST_MODE=1 a
non-loopback endpoint is refused before any connection is made.
"""

from __future__ import annotations

import base64
import hashlib
import http.server
import json
import logging
import os
import secrets
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import webbrowser
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from ..core.config import (
    ENV_CLIENT_ID,
    ENV_CLIENT_SECRET,
    Endpoints,
    ensure_private_file,
    get_config_dir,
    get_endpoints,
    get_settings_db_path,
    get_timings,
    guard_url,
)
from ..core.db import SettingsDB
from ..core.models import Account

logger = logging.getLogger(__name__)

DEFAULT_SCOPES: List[str] = [
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
]

PENDING_LOGINS_FILE = "pending_logins.json"
PENDING_LOGIN_TTL = 3600.0

# Account extras key that marks an account whose refresh token was rejected.
AUTH_STATE_KEY = "auth_state"
AUTH_STATE_INVALID = "invalid"


class AuthError(Exception):
    """Raised when authentication or token exchange fails."""

    def __init__(self, message: str, status: Optional[int] = None, error: Optional[str] = None) -> None:
        super().__init__(message)
        self.status = status
        self.error = error


class InvalidGrantError(AuthError):
    """The token endpoint rejected the refresh token (revoked, expired or the
    client was deleted). Only a new login can fix this."""


def _parse_error(status: int, body: str) -> Optional[str]:
    try:
        data = json.loads(body)
    except ValueError:
        return None
    if isinstance(data, dict):
        err = data.get("error")
        if isinstance(err, str):
            return err
        if isinstance(err, dict):
            return str(err.get("status") or err.get("message") or "")
    return None


def _http_request(
    url: str,
    method: str = "GET",
    data: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: float = 20.0,  # raw requests (token, userinfo) use 20 s
) -> Dict[str, Any]:
    """Execute an HTTP request and parse a JSON body using httpx."""
    import httpx  # type: ignore

    guard_url(url)
    req_headers = headers.copy() if headers else {}
    try:
        with httpx.Client(timeout=timeout) as client:
            if method.upper() == "POST":
                resp = client.post(url, data=data, headers=req_headers)
            else:
                resp = client.get(url, headers=req_headers)
    except httpx.HTTPError as exc:
        raise AuthError(f"Request to {url} failed: {exc}") from exc
    if not resp.is_success:
        raise AuthError(
            f"HTTP {resp.status_code} from {url}: {resp.text}",
            status=resp.status_code,
            error=_parse_error(resp.status_code, resp.text),
        )
    return resp.json() if resp.content else {}


def _base64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("utf-8").rstrip("=")


def _sign_rs256(data_bytes: bytes, private_key_pem: str) -> str:
    """Sign payload with RS256 using cryptography library or openssl CLI fallback."""
    try:
        from cryptography.hazmat.primitives import hashes, serialization  # type: ignore
        from cryptography.hazmat.primitives.asymmetric import padding  # type: ignore

        private_key = serialization.load_pem_private_key(private_key_pem.encode("utf-8"), password=None)
        sig = private_key.sign(data_bytes, padding.PKCS1v15(), hashes.SHA256())
        return _base64url_encode(sig)
    except ImportError:
        pass

    # A token refresh during a dry run must not stage the key on disk.
    with os.fdopen(os.memfd_create("yagds-key"), "w+b") as key:
        key.write(private_key_pem.encode("utf-8"))
        key.seek(0)
        fd = key.fileno()
        try:
            proc = subprocess.run(
                ["openssl", "dgst", "-sha256", "-sign", f"/proc/self/fd/{fd}"],
                pass_fds=(fd,),
                input=data_bytes,
                capture_output=True,
                check=True,
            )
        except subprocess.CalledProcessError as exc:
            raise AuthError(f"OpenSSL signature generation failed: {exc.stderr.decode('utf-8', errors='replace')}") from exc
        return _base64url_encode(proc.stdout)


def parse_redirect(code_or_url: str) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """Return (code, state, error) from a pasted redirect URL or a bare code."""
    raw = code_or_url.strip()
    if "code=" in raw or "error=" in raw:
        parsed = urllib.parse.urlparse(raw)
        params = urllib.parse.parse_qs(parsed.query)
        code = params.get("code", [None])[0]
        state = params.get("state", [None])[0]
        error = params.get("error", [None])[0]
        return code, state, error
    return (raw or None), None, None


# A browser sends its request the moment it connects, so a connection that has
# said nothing after this long is not the redirect: it is dropped, and the
# server (which handles one connection at a time) goes on to the next one. It
# is the most a silent connection (a browser's speculative one, a scanner) can
# delay the real redirect. It never reaches past the login's own deadline.
LOGIN_CONNECTION_TIMEOUT = 3.0

# How often the serving thread looks up from `accept` to see that the login
# is over.
_LOGIN_POLL_INTERVAL = 0.05


class _LoopbackServer(http.server.HTTPServer):
    """Receives the OAuth redirect on 127.0.0.1, one connection at a time.

    `serve_login` runs in ONE thread of its own (the serving thread), started
    before the browser is opened, so the redirect is answered even while
    `webbrowser.open` is still running (an opener that waits for the answer
    page). The calling thread opens the browser, sets the deadline, waits for
    `answered` and then calls `close`.

    Shared values and who touches them (all under `_lock`, except where
    noted):
    - `redirect_url`: written once by the serving thread (`accept_redirect`),
      read by the caller after `close()` has joined the serving thread.
    - `failure`: written by the serving thread only (`handle_error`, or the
      serving loop), read by the caller after `close()`.
    - `deadline` (monotonic time or None): written once by the caller, read by
      the serving thread. None until the browser opener has returned; the
      login's time starts then, as it always did.
    - `_closed`: written once by the caller (`close`), read by the serving
      thread.
    - `_active`: the connection being handled; set and cleared by the serving
      thread, read by the caller, which shuts it down to wake a blocked read.
    - `answered`: an Event the serving thread sets when the redirect has been
      accepted and its answer page written (`do_GET`), when a failure is
      stored, and when the thread ends; the caller waits for it. The thread
      goes on answering (also further requests, with the same page, which do
      not replace the stored URL) until `close()`.

    A browser, a prefetch or a port scanner may connect and then close or
    reset the connection, or say nothing. That is not an error of the login,
    and the default `handle_error` would print a traceback to stderr, where
    the user (or a script that reads `yagds --json account add`) would see it.
    A connection error of the client is therefore only logged at debug level;
    any other exception is kept in `failure` and fails the login."""

    def __init__(self, address: Tuple[str, int], redirect_uri: str) -> None:
        super().__init__(address, _LoopbackHandler)
        self.redirect_uri = redirect_uri
        self.timeout = _LOGIN_POLL_INTERVAL  # `handle_request` returns after this if nobody connects
        self.redirect_url: Optional[str] = None
        self.failure: Optional[BaseException] = None
        self.deadline: Optional[float] = None
        self.answered = threading.Event()
        self._closed = False
        self._active: Optional[socket.socket] = None
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self.serve_login, name="yagds-login-redirect", daemon=True)

    # -- the calling thread ------------------------------------------------

    def start(self) -> None:
        self._thread.start()

    def set_deadline(self, deadline: float) -> None:
        with self._lock:
            self.deadline = deadline

    def close(self) -> None:
        """End the serving thread (waking it if it waits on a connection), join
        it and close the listener. Safe to call on every path."""
        with self._lock:
            self._closed = True
            if self._active is not None:
                try:
                    self._active.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        started = self._thread.ident is not None  # joining a thread that has ended returns at once
        try:
            if started:
                self._thread.join()
        finally:
            self.server_close()  # also when the join is interrupted (Ctrl-C)
            if started:
                self._thread.join(1.0)  # the connection is shut down: it ends at once; bounded if not

    # -- the serving thread ------------------------------------------------

    def serve_login(self) -> None:
        try:
            while not self._over():
                self.handle_request()
                with self._lock:
                    if self.failure is not None:
                        break
        except Exception as exc:  # noqa: BLE001 - reported as the login's failure
            with self._lock:
                if self.failure is None:
                    self.failure = exc
        finally:
            # However the loop ended, nobody serves the listener any more: a
            # later connection is refused at once instead of waiting for ever.
            self.server_close()
            self.answered.set()

    def _over(self) -> bool:
        with self._lock:
            return self._closed

    def _expired(self) -> bool:  # call with the lock held
        return self.deadline is not None and time.monotonic() >= self.deadline

    def connection_timeout(self) -> float:
        """Inactivity timeout for a new connection: never beyond the deadline."""
        with self._lock:
            if self.deadline is None:
                return LOGIN_CONNECTION_TIMEOUT
            return max(min(LOGIN_CONNECTION_TIMEOUT, self.deadline - time.monotonic()), 0.001)

    def track(self, conn: Optional[socket.socket]) -> None:
        """Note the connection being handled (None: it is done). One that is
        taken after `close()` is shut down at once."""
        with self._lock:
            self._active = conn
            if conn is not None and self._closed:
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def accept_redirect(self, path: str) -> bool:
        """The first request is the redirect, if the login is still open: after
        the deadline (or `close`) a request that completes is not accepted, and
        a second one cannot replace the first."""
        with self._lock:
            if self._closed or self._expired():
                return False
            if self.redirect_url is None:
                self.redirect_url = self.redirect_uri.rstrip("/") + path
            return True

    def handle_error(self, request: Any, client_address: Any) -> None:
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionError, TimeoutError)):
            logger.debug("Login redirect server: connection from %s failed", client_address, exc_info=True)
            return
        with self._lock:
            if self.failure is None and exc is not None:
                self.failure = exc
        self.answered.set()


class _LoopbackHandler(http.server.BaseHTTPRequestHandler):
    def setup(self) -> None:
        server: _LoopbackServer = self.server  # type: ignore[assignment]
        self.timeout = server.connection_timeout()
        super().setup()
        server.track(self.connection)

    def finish(self) -> None:
        self.server.track(None)  # type: ignore[attr-defined]
        super().finish()

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        pass

    def do_GET(self) -> None:
        server: _LoopbackServer = self.server  # type: ignore[assignment]
        # The redirect is in hand once the request is read: a browser that
        # closes before it reads the answer does not lose it. A request that
        # completes after the login's deadline is not the redirect.
        if not server.accept_redirect(self.path):
            self.close_connection = True
            return
        # A client's connection error while the answer page is written does not
        # fail the login (the redirect arrived). Any other exception is a bug
        # of yagds's own handler: it is not caught here, `handle_error` keeps it
        # and the login fails with it named.
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(b"yagds received the authorization response. You can close this window.")
        except (ConnectionError, TimeoutError):
            logger.debug("Login redirect server: the browser went away before the answer", exc_info=True)
        finally:
            # The caller closes the server once this is set; it is set after the
            # page is written so that `close()` does not cut the answer off.
            server.answered.set()


class AuthManager:
    """Handles OAuth2 and service-account authorization and the token lifecycle."""

    def __init__(
        self,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
        client_secrets_path: Optional[Union[str, Path]] = None,
        settings_db: Optional[SettingsDB] = None,
        config_dir: Optional[Union[str, Path]] = None,
        endpoints: Optional[Endpoints] = None,
    ) -> None:
        self.config_dir = get_config_dir(config_dir, create=settings_db is None or not settings_db.in_memory)
        self.settings_db = settings_db or SettingsDB(get_settings_db_path(self.config_dir))
        self.endpoints = endpoints or get_endpoints(self.config_dir)
        self.client_id = client_id or os.getenv(ENV_CLIENT_ID)
        self.client_secret = client_secret or os.getenv(ENV_CLIENT_SECRET)
        self._locks: Dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()

        if not (self.client_id and self.client_secret):
            resolved = self._resolve_client_secrets_path(client_secrets_path)
            if resolved and resolved.exists():
                self.load_client_secrets(resolved)

    # -- client credentials ----------------------------------------------------------

    def _resolve_client_secrets_path(self, custom_path: Optional[Union[str, Path]]) -> Optional[Path]:
        if custom_path:
            return Path(custom_path).expanduser().resolve()
        default_file = self.config_dir / "client_secrets.json"
        return default_file if default_file.exists() else None

    def load_client_secrets(self, path: Union[str, Path]) -> None:
        """Read client id and secret from a Google client_secrets.json file."""
        p = Path(path).expanduser()
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
        except Exception as exc:
            raise AuthError(f"Failed to read client secrets from {p}: {exc}") from exc
        section = data.get("installed") or data.get("web") or data
        self.client_id = section.get("client_id", self.client_id)
        self.client_secret = section.get("client_secret", self.client_secret)


    def _ensure_oauth_credentials(self) -> Tuple[str, str]:
        if not self.client_id or not self.client_secret:
            raise AuthError(
                "OAuth client credentials required. Set YAGDS_CLIENT_ID and YAGDS_CLIENT_SECRET, "
                "or provide client_secrets.json in the config directory"
            )
        return self.client_id, self.client_secret

    # -- pending logins (PKCE verifier + redirect URI, shared across processes) -----

    def _pending_path(self) -> Path:
        return self.config_dir / PENDING_LOGINS_FILE

    def _load_pending(self) -> List[Dict[str, Any]]:
        p = self._pending_path()
        if not p.exists():
            return []
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return []
        now = time.time()
        return [e for e in data if isinstance(e, dict) and now - float(e.get("created", 0)) < PENDING_LOGIN_TTL]

    def _save_pending(self, entries: List[Dict[str, Any]]) -> None:
        p = self._pending_path()
        ensure_private_file(p)
        tmp = p.with_suffix(".tmp")
        ensure_private_file(tmp)
        tmp.write_text(json.dumps(entries[-10:]), encoding="utf-8")
        os.replace(tmp, p)

    def get_authorization_url(
        self,
        redirect_uri: Optional[str] = None,
        state: Optional[str] = None,
        scopes: Optional[List[str]] = None,
        login_hint: Optional[str] = None,
    ) -> Tuple[str, str]:
        """Build the consent URL and remember the PKCE verifier for the exchange.

        Returns (url, state). The redirect goes to a loopback address; in the
        headless flow nothing listens there and the user pastes the URL the
        browser was sent to (or just its code)."""
        client_id, _ = self._ensure_oauth_credentials()
        if redirect_uri is None:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]
            redirect_uri = f"http://127.0.0.1:{port}/"
        state = state or secrets.token_urlsafe(24)
        verifier = secrets.token_urlsafe(48)
        challenge = _base64url_encode(hashlib.sha256(verifier.encode("ascii")).digest())
        params = {
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": " ".join(scopes or DEFAULT_SCOPES),
            "access_type": "offline",
            "prompt": "consent",
            "state": state,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        }
        if login_hint:
            params["login_hint"] = login_hint
        entries = self._load_pending()
        entries.append({"state": state, "verifier": verifier, "redirect_uri": redirect_uri, "created": time.time()})
        self._save_pending(entries)
        return f"{guard_url(self.endpoints.auth)}?{urllib.parse.urlencode(params)}", state

    def _take_pending(self, state: Optional[str]) -> Optional[Dict[str, Any]]:
        entries = self._load_pending()
        if not entries:
            return None
        chosen: Optional[Dict[str, Any]] = None
        if state:
            for e in entries:
                if e.get("state") == state:
                    chosen = e
            if chosen is None:
                raise AuthError("The redirect's state does not match any login started here (possible CSRF).")
        else:
            chosen = entries[-1]
        self._save_pending([e for e in entries if e is not chosen])
        return chosen

    def exchange_code_for_tokens(
        self,
        code: str,
        redirect_uri: str,
        code_verifier: Optional[str] = None,
    ) -> Dict[str, Any]:
        client_id, client_secret = self._ensure_oauth_credentials()
        payload = {
            "code": code,
            "client_id": client_id,
            "client_secret": client_secret,
            "redirect_uri": redirect_uri,
            "grant_type": "authorization_code",
        }
        if code_verifier:
            payload["code_verifier"] = code_verifier
        return _http_request(self.endpoints.token, method="POST", data=payload)

    # -- login flows -----------------------------------------------------------------

    def login_with_manual_code(self, auth_code_or_url: str, redirect_uri: Optional[str] = None,
                               store_new: bool = True) -> Account:
        """Finish a login from a pasted redirect URL or bare authorization code.
        With store_new=False an account not stored yet is returned without
        being written (the caller stores it once its setup is validated)."""
        code, state, error = parse_redirect(auth_code_or_url)
        if error:
            raise AuthError(f"Authorization was refused: {error}")
        if not code:
            raise AuthError("No authorization code found in the input")
        pending = self._take_pending(state)
        verifier = None
        if pending is not None:
            redirect_uri = redirect_uri or pending["redirect_uri"]
            verifier = pending["verifier"]
        if not redirect_uri:
            raise AuthError("No login in progress: request a login URL first")
        token_data = self.exchange_code_for_tokens(code, redirect_uri=redirect_uri, code_verifier=verifier)
        return self._finish_login_flow(token_data, account_type="oauth2", store_new=store_new)

    def login_with_browser(self, scopes: Optional[List[str]] = None, timeout: float = 120.0,
                           open_browser: bool = True, *, store_new: bool = True) -> Account:
        """Interactive loopback flow: listen on 127.0.0.1:<port> for the redirect."""
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        redirect_uri = f"http://127.0.0.1:{port}/"
        auth_url, _state = self.get_authorization_url(redirect_uri=redirect_uri, scopes=scopes)

        server = _LoopbackServer(("127.0.0.1", port), redirect_uri)
        try:
            server.start()  # answers from now on, also while the browser opener runs
            if open_browser:
                try:
                    webbrowser.open(auth_url)
                except Exception:
                    pass
            deadline = time.monotonic() + timeout
            server.set_deadline(deadline)
            server.answered.wait(max(deadline - time.monotonic(), 0))
        finally:
            server.close()  # on success, timeout, error and Ctrl-C alike: joined and closed
        # The serving thread has ended: its values are ours to read.
        redirect_url, failure = server.redirect_url, server.failure
        if failure is not None:
            raise AuthError(f"The login redirect server failed: {type(failure).__name__}: {failure}") from failure
        if redirect_url is None:
            raise AuthError(f"Authorization timed out after {timeout} seconds.")
        return self.login_with_manual_code(redirect_url, store_new=store_new)


    def login_with_service_account(
        self,
        service_account_json_path: Union[str, Path],
        scopes: Optional[List[str]] = None,
        *,
        store_new: bool = True,
    ) -> Account:
        """Authenticate using a Google Cloud service-account JSON key."""
        path = Path(service_account_json_path).expanduser().resolve()
        if not path.exists():
            raise AuthError(f"Service account key file not found: {path}")
        try:
            sa_data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise AuthError(f"Invalid service account JSON key: {exc}") from exc
        client_email = sa_data.get("client_email")
        if not client_email or not sa_data.get("private_key"):
            raise AuthError("Service account key is missing 'client_email' or 'private_key'")
        token_data = self._exchange_jwt_for_service_account(sa_data, scopes=scopes)
        return self._finish_login_flow(
            token_data,
            account_type="service_account",
            sa_data=sa_data,
            fallback_id=sa_data.get("client_id", client_email),
            fallback_email=client_email,
            store_new=store_new,
        )

    def _exchange_jwt_for_service_account(self, sa_data: Dict[str, Any], scopes: Optional[List[str]] = None) -> Dict[str, Any]:
        """Sign an RS256 assertion and exchange it at the key's own token_uri."""
        token_uri = sa_data.get("token_uri") or self.endpoints.token
        guard_url(token_uri)
        now = int(time.time())
        header = {"alg": "RS256", "typ": "JWT"}
        claims = {
            "iss": sa_data["client_email"],
            "scope": " ".join(scopes or DEFAULT_SCOPES),
            "aud": token_uri,
            "exp": now + 3600,
            "iat": now,
        }
        signing_input = f"{_base64url_encode(json.dumps(header).encode())}.{_base64url_encode(json.dumps(claims).encode())}"
        signature_b64 = _sign_rs256(signing_input.encode("utf-8"), sa_data["private_key"])
        payload = {
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": f"{signing_input}.{signature_b64}",
        }
        return _http_request(token_uri, method="POST", data=payload)

    def _finish_login_flow(
        self,
        token_data: Dict[str, Any],
        account_type: str,
        sa_data: Optional[Dict[str, Any]] = None,
        fallback_id: Optional[str] = None,
        fallback_email: Optional[str] = None,
        store_new: bool = True,
    ) -> Account:
        """Fetch identity and quota, then create or update the account record
        (a new account only if store_new)."""
        access_token = token_data.get("access_token")
        if not access_token:
            raise AuthError("Missing access_token in token response")
        refresh_token = token_data.get("refresh_token")
        expires_in = int(token_data.get("expires_in", 3600))
        headers = {"Authorization": f"Bearer {access_token}"}

        user_info: Dict[str, Any] = {}
        try:
            user_info = _http_request(self.endpoints.userinfo, headers=headers)
        except AuthError as exc:
            logger.info("userinfo unavailable: %s", exc.status or exc)
        about_info: Dict[str, Any] = {}
        try:
            about_info = _http_request(f"{self.endpoints.drive_api}/about?fields=user,storageQuota", headers=headers)
        except AuthError as exc:
            logger.info("about unavailable: %s", exc.status or exc)

        about_user = about_info.get("user", {}) if isinstance(about_info.get("user"), dict) else {}
        account_id = user_info.get("sub") or about_user.get("permissionId") or fallback_id
        if not account_id:
            raise AuthError("Could not determine the account id (userinfo and about both failed)")
        email = user_info.get("email") or about_user.get("emailAddress") or fallback_email or f"{account_id}@drive"
        name = user_info.get("name") or about_user.get("displayName") or email.split("@")[0]
        photo_url = user_info.get("picture") or about_user.get("photoLink")
        quota = about_info.get("storageQuota", {}) or {}
        quota_info = {
            "limit_bytes": int(quota["limit"]) if quota.get("limit") is not None else -1,
            "usage_bytes": int(quota.get("usage", 0) or 0),
            "usage_in_drive": int(quota.get("usageInDrive", 0) or 0),
        }

        existing = self.settings_db.get_account(str(account_id))
        extras: Dict[str, Any] = dict(existing.extras) if existing else {}
        extras.update({
            "account_type": account_type,
            "access_token": access_token,
            "token_expiry": time.time() + expires_in,
            "token_lifetime": expires_in,
            "quota_info": quota_info,
        })
        extras.pop(AUTH_STATE_KEY, None)
        if refresh_token:
            extras["refresh_token"] = refresh_token
        elif account_type == "oauth2" and not extras.get("refresh_token"):
            raise AuthError("The token response carried no refresh token; retry the login (consent is forced)")
        if self.client_id:
            extras["api_id"] = self.client_id
        if self.client_secret:
            extras["api_secret"] = self.client_secret
        if sa_data:
            extras["service_account_key"] = sa_data

        account = Account(
            id=str(account_id), cloud="gd", email=email, name=name, photo_url=photo_url,
            read_only=False, extras=extras,
            added_at=existing.added_at if existing else None,
        )
        if existing is not None or store_new:
            self.settings_db.add_account(account)
        return account

    # -- token lifecycle -------------------------------------------------------------

    def _lock_for(self, account_id: str) -> threading.Lock:
        with self._locks_guard:
            return self._locks.setdefault(account_id, threading.Lock())

    def is_auth_invalid(self, account_id: str) -> bool:
        acc = self.settings_db.get_account(account_id)
        return bool(acc and acc.extras.get(AUTH_STATE_KEY) == AUTH_STATE_INVALID)

    def refresh_access_token(self, account_id: str, token_used: Optional[str] = None) -> str:
        """Refresh the access token and persist it.

        If `token_used` is given and the stored token already differs from it,
        another caller refreshed in the meantime and that token is returned.
        Raises InvalidGrantError when the token endpoint rejects the grant
        (400/401); other failures raise AuthError and are transient."""
        with self._lock_for(account_id):
            account = self.settings_db.get_account(account_id)
            if not account:
                raise AuthError(f"Account {account_id} not found in database")
            extras = account.extras
            if extras.get(AUTH_STATE_KEY) == AUTH_STATE_INVALID:
                raise InvalidGrantError(f"Account {account.email} needs to log in again")
            if token_used is not None and extras.get("access_token") and extras["access_token"] != token_used:
                return str(extras["access_token"])

            try:
                if extras.get("account_type", "oauth2") == "service_account":
                    sa_data = extras.get("service_account_key")
                    if not sa_data:
                        raise InvalidGrantError(f"Account {account_id} is missing service account key credentials")
                    token_data = self._exchange_jwt_for_service_account(sa_data)
                else:
                    refresh_token = extras.get("refresh_token")
                    client_id = extras.get("api_id", self.client_id)
                    client_secret = extras.get("api_secret", self.client_secret)
                    if not refresh_token:
                        raise InvalidGrantError(f"No refresh token stored for account {account_id}")
                    if not client_id:
                        raise InvalidGrantError(f"No client credentials available for account {account_id}")
                    payload = {
                        "client_id": client_id,
                        "refresh_token": refresh_token,
                        "grant_type": "refresh_token",
                    }
                    if client_secret:
                        payload["client_secret"] = client_secret
                    token_data = _http_request(self.endpoints.token, method="POST", data=payload)
            except InvalidGrantError:
                self._mark_invalid(account_id)
                raise
            except AuthError as exc:
                if exc.status in (400, 401):
                    self._mark_invalid(account_id)
                    raise InvalidGrantError(
                        f"Refresh token for {account.email} was rejected ({exc.error or exc.status})",
                        status=exc.status, error=exc.error,
                    ) from exc
                raise

            new_access_token = token_data.get("access_token")
            if not new_access_token:
                raise AuthError("Token endpoint returned no access_token")
            expires_in = int(token_data.get("expires_in", 3600))
            updates: Dict[str, Any] = {
                "access_token": new_access_token,
                "token_expiry": time.time() + expires_in,
                "token_lifetime": expires_in,
            }
            if token_data.get("refresh_token"):
                updates["refresh_token"] = token_data["refresh_token"]
            self.settings_db.update_account_extras(account_id, updates)
            logger.info("New access token for %s expires in %d s", account.email, expires_in)
            return str(new_access_token)

    def _mark_invalid(self, account_id: str) -> None:
        try:
            self.settings_db.update_account_extras(account_id, {AUTH_STATE_KEY: AUTH_STATE_INVALID})
        except Exception:
            logger.exception("Could not record the invalid-token state")

    def get_valid_access_token(self, account_id: str, margin_seconds: Optional[float] = None) -> str:
        """Return a usable access token, refreshing it ahead of expiry.

        The token is refreshed once less than `margin` seconds remain, where
        margin is YAGDS_TOKEN_REFRESH_MARGIN (600 s) but never more
        than half the token's lifetime."""
        account = self.settings_db.get_account(account_id)
        if not account:
            raise AuthError(f"Account {account_id} not found")
        extras = account.extras
        if extras.get(AUTH_STATE_KEY) == AUTH_STATE_INVALID:
            raise InvalidGrantError(f"Account {account.email} needs to log in again")
        access_token = extras.get("access_token")
        expiry = float(extras.get("token_expiry", 0.0) or 0.0)
        lifetime = float(extras.get("token_lifetime", 3600) or 3600)
        margin = get_timings().token_refresh_margin if margin_seconds is None else margin_seconds
        margin = min(margin, lifetime / 2.0)
        if access_token and (expiry - time.time()) > margin:
            return str(access_token)
        return self.refresh_access_token(account_id, token_used=access_token)

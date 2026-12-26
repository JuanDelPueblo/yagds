"""OAuth 2.0 for installed apps, as described in Google's "OAuth 2.0 for
iOS & Desktop Apps" guide (loopback redirect, PKCE, refresh tokens).

The authorization endpoint consents automatically as a configured user, so a
headless test can follow the 302 redirect and pick the code off the
loopback URL. Tests can make the next consent deny instead.
"""

from __future__ import annotations

import base64
import hashlib
import json
import threading
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple
from urllib.parse import urlencode, urlparse

from .errors import OAuthError
from .state import Store

APPDATA_SCOPE = "https://www.googleapis.com/auth/drive.appdata"
DRIVE_SCOPES = {
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/drive.file",
    "https://www.googleapis.com/auth/drive.appdata",
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/drive.metadata",
    "https://www.googleapis.com/auth/drive.metadata.readonly",
}
DRIVE_WRITE_SCOPES = {
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/drive.file",
    "https://www.googleapis.com/auth/drive.appdata",
}
IDENTITY_SCOPES = {
    "openid", "email", "profile",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
}
DEFAULT_SCOPES = (
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
)


@dataclass
class Client:
    client_id: str
    client_secret: str


@dataclass
class AuthCode:
    code: str
    client_id: str
    redirect_uri: str
    email: str
    scopes: Tuple[str, ...]
    expires: float
    offline: bool
    force_refresh: bool
    challenge: Optional[str]
    method: str
    used: bool = False


@dataclass
class AccessToken:
    token: str
    email: str
    scopes: Tuple[str, ...]
    expires: float
    client_id: str
    refresh: Optional[str] = None
    revoked: bool = False


@dataclass
class RefreshToken:
    token: str
    email: str
    scopes: Tuple[str, ...]
    client_id: str
    revoked: bool = False


@dataclass
class OAuthState:
    store: Store
    clients: Dict[str, Client] = field(default_factory=dict)
    codes: Dict[str, AuthCode] = field(default_factory=dict)
    access: Dict[str, AccessToken] = field(default_factory=dict)
    refresh: Dict[str, RefreshToken] = field(default_factory=dict)
    consent_user: Optional[str] = None
    deny_next: int = 0
    granted: Set[Tuple[str, str]] = field(default_factory=set)  # (email, client_id) with a live refresh token
    lock: threading.RLock = field(default_factory=threading.RLock)

    def add_client(self, client_id: str, client_secret: str) -> Client:
        c = Client(client_id, client_secret)
        self.clients[client_id] = c
        return c

    # -- tokens for tests that skip the browser flow -----------------------------

    def issue(
        self,
        email: str,
        scopes: Tuple[str, ...] = DEFAULT_SCOPES,
        client_id: Optional[str] = None,
        expires_in: Optional[int] = None,
        with_refresh: bool = True,
    ) -> Dict[str, object]:
        with self.lock:
            self.store.user(email)
            cid = client_id or next(iter(self.clients))
            rt = None
            if with_refresh:
                rt = RefreshToken(self.store.new_token("1//0g", 60), email, tuple(scopes), cid)
                self.refresh[rt.token] = rt
                self.granted.add((email, cid))
            return self._mint(email, tuple(scopes), cid, rt.token if rt else None, expires_in)

    def _mint(self, email: str, scopes: Tuple[str, ...], cid: str, refresh: Optional[str],
              expires_in: Optional[int] = None) -> Dict[str, object]:
        ttl = self.store.options.access_token_ttl if expires_in is None else expires_in
        at = AccessToken(self.store.new_token("ya29.a0", 120), email, scopes, self.store.clock.now() + ttl, cid, refresh)
        self.access[at.token] = at
        out: Dict[str, object] = {
            "access_token": at.token,
            "expires_in": ttl,
            "scope": " ".join(scopes),
            "token_type": "Bearer",
        }
        if refresh:
            out["refresh_token"] = refresh
        if set(scopes) & IDENTITY_SCOPES:
            out["id_token"] = self._id_token(email, cid)
        return out

    def _id_token(self, email: str, cid: str) -> str:
        u = self.store.user(email)
        now = int(self.store.clock.now())

        def b64(d: dict) -> str:
            return base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")

        header = {"alg": "none", "typ": "JWT", "kid": "fakedrive"}
        payload = {
            "iss": "https://accounts.google.com", "aud": cid, "sub": u.sub, "email": email,
            "email_verified": True, "iat": now, "exp": now + 3600, "name": u.name,
        }
        return f"{b64(header)}.{b64(payload)}.fakesig"

    def expire_all(self) -> None:
        with self.lock:
            now = self.store.clock.now()
            for at in self.access.values():
                at.expires = min(at.expires, now - 1)

    def revoke_user(self, email: str) -> None:
        with self.lock:
            for at in self.access.values():
                if at.email == email:
                    at.revoked = True
            for rt in self.refresh.values():
                if rt.email == email:
                    rt.revoked = True
            self.granted = {g for g in self.granted if g[0] != email}

    def check_access(self, token: Optional[str]) -> Optional[AccessToken]:
        """Return the token record if valid, None if invalid/expired/revoked."""
        with self.lock:
            if not token:
                return None
            at = self.access.get(token)
            if at is None or at.revoked or at.expires <= self.store.clock.now():
                return None
            if at.refresh and self.refresh.get(at.refresh) and self.refresh[at.refresh].revoked:
                return None
            return at

    # -- authorization endpoint ---------------------------------------------------

    def authorize(self, q: Dict[str, str]) -> Tuple[int, Dict[str, str], bytes]:
        """GET /o/oauth2/v2/auth. Returns (status, headers, body)."""
        with self.lock:
            cid = q.get("client_id")
            if not cid or cid not in self.clients:
                return 401, {"Content-Type": "text/html"}, b"<h1>Error 401: invalid_client</h1>The OAuth client was not found."
            ruri = q.get("redirect_uri")
            if not ruri or not _loopback_redirect_ok(ruri):
                return 400, {"Content-Type": "text/html"}, b"<h1>Error 400: redirect_uri_mismatch</h1>"
            if q.get("response_type") != "code":
                return 400, {"Content-Type": "text/html"}, b"<h1>Error 400: invalid_request</h1>response_type"
            scope = q.get("scope", "").split()
            if not scope:
                return 400, {"Content-Type": "text/html"}, b"<h1>Error 400: invalid_request</h1>Missing required parameter: scope"
            method = q.get("code_challenge_method", "plain")
            if "code_challenge" in q and method not in ("S256", "plain"):
                return 400, {"Content-Type": "text/html"}, b"<h1>Error 400: invalid_request</h1>code_challenge_method"
            state = q.get("state")
            params: List[Tuple[str, str]] = []
            if self.deny_next > 0:
                self.deny_next -= 1
                params.append(("error", "access_denied"))
            else:
                email = q.get("login_hint") if q.get("login_hint") in self.store.users else self.consent_user
                if email is None:
                    email = next(iter(self.store.users))
                code = AuthCode(
                    code=self.store.new_token("4/0A", 70),
                    client_id=cid,
                    redirect_uri=ruri,
                    email=email,
                    scopes=tuple(scope),
                    expires=self.store.clock.now() + self.store.options.auth_code_ttl,
                    offline=q.get("access_type") == "offline",
                    force_refresh="consent" in q.get("prompt", "").split(),
                    challenge=q.get("code_challenge"),
                    method=method,
                )
                self.codes[code.code] = code
                params.append(("code", code.code))
                params.append(("scope", " ".join(scope)))
            if state is not None:
                params.insert(0, ("state", state))
            sep = "&" if "?" in ruri else "?"
            return 302, {"Location": ruri + sep + urlencode(params)}, b""

    # -- token endpoint -------------------------------------------------------------

    def token(self, form: Dict[str, str]) -> Dict[str, object]:
        with self.lock:
            grant = form.get("grant_type")
            if not grant:
                raise OAuthError(400, "unsupported_grant_type", "Invalid grant_type: ")
            cid = form.get("client_id")
            if not cid:
                raise OAuthError(400, "invalid_request", "Could not determine client ID from request.")
            client = self.clients.get(cid)
            if client is None:
                raise OAuthError(401, "invalid_client", "The OAuth client was not found.")
            if form.get("client_secret") is not None and form.get("client_secret") != client.client_secret:
                raise OAuthError(401, "invalid_client", "Unauthorized")
            if grant == "authorization_code":
                return self._exchange(form, client)
            if grant == "refresh_token":
                return self._refresh(form, client)
            raise OAuthError(400, "unsupported_grant_type", f"Invalid grant_type: {grant}")

    def _exchange(self, form: Dict[str, str], client: Client) -> Dict[str, object]:
        code_s = form.get("code")
        if not code_s:
            raise OAuthError(400, "invalid_request", "Missing required parameter: code")
        code = self.codes.get(code_s)
        if code is None or code.used or code.expires <= self.store.clock.now() or code.client_id != client.client_id:
            raise OAuthError(400, "invalid_grant", "Malformed auth code.")
        if form.get("redirect_uri") != code.redirect_uri:
            raise OAuthError(400, "redirect_uri_mismatch", "Bad Request")
        if code.challenge is not None:
            verifier = form.get("code_verifier")
            if not verifier:
                raise OAuthError(400, "invalid_grant", "Missing code verifier.")
            if code.method == "S256":
                calc = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
            else:
                calc = verifier
            if calc != code.challenge:
                raise OAuthError(400, "invalid_grant", "Invalid code verifier.")
        code.used = True
        key = (code.email, client.client_id)
        rt_token = None
        # Google returns a refresh token on the first offline consent, or
        # again when prompt=consent forces a fresh grant.
        if code.offline and (key not in self.granted or code.force_refresh):
            rt = RefreshToken(self.store.new_token("1//0g", 60), code.email, code.scopes, client.client_id)
            self.refresh[rt.token] = rt
            self.granted.add(key)
            rt_token = rt.token
        return self._mint(code.email, code.scopes, client.client_id, rt_token)

    def _refresh(self, form: Dict[str, str], client: Client) -> Dict[str, object]:
        tok = form.get("refresh_token")
        if not tok:
            raise OAuthError(400, "invalid_request", "Missing required parameter: refresh_token")
        rt = self.refresh.get(tok)
        if rt is None or rt.revoked or rt.client_id != client.client_id:
            raise OAuthError(400, "invalid_grant", "Token has been expired or revoked.")
        out = self._mint(rt.email, rt.scopes, client.client_id, None)
        # The new access token is still tied to this refresh token for revocation.
        self.access[out["access_token"]].refresh = rt.token
        return out

    def revoke(self, token: Optional[str]) -> bool:
        with self.lock:
            if not token:
                return False
            if token in self.access:
                at = self.access[token]
                at.revoked = True
                if at.refresh and at.refresh in self.refresh:
                    self.refresh[at.refresh].revoked = True
                    self.granted.discard((at.email, at.client_id))
                return True
            if token in self.refresh:
                rt = self.refresh[token]
                rt.revoked = True
                self.granted.discard((rt.email, rt.client_id))
                for at in self.access.values():
                    if at.refresh == token:
                        at.revoked = True
                return True
            return False


def _loopback_redirect_ok(uri: str) -> bool:
    try:
        u = urlparse(uri)
    except ValueError:
        return False
    return u.scheme == "http" and u.hostname in ("127.0.0.1", "localhost", "::1")

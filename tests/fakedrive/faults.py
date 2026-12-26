"""Fault injection rules.

A rule matches requests by method, path regex and query-parameter subset.
It fires on the `nth` matching request and keeps firing for `times`
matches (None means forever). Actions:

    error           respond with a Google-shaped error (preset name or explicit
                    status/reason/message), optional Retry-After; with
                    `raw_body` set, send that body verbatim instead (for the
                    HTML 502/503 pages Google front ends return), with
                    `content_type` (default text/html)
    drop            close the connection without sending any response
    drop_request    read `after_bytes` of the request body, then close without
                    a response (dropped mid-upload); for a resumable chunk,
                    `persist_bytes` of it are kept by the session first
    truncate        send the real status and headers (full Content-Length) but
                    only `after_bytes` of the body, then close (dropped
                    mid-download / truncated body)
    delay           sleep `seconds`, then handle normally (slow response)
    hold            wait until the test calls `rule.release()` (at most
                    `seconds`, default 60, so a test that forgets cannot hang
                    the fake), then handle normally: a response that arrives
                    exactly when the test says
    hold_reply      handle the request at once (the store changes, the
                    request is logged), then wait until `rule.release()` (at
                    most `seconds`, default 60) before sending the answer: a
                    change made in Drive whose answer the client has not had
                    yet
    stall           send the real status and headers and `after_bytes` of the
                    body, then send nothing more for `seconds` with the
                    connection open (a transfer stalled mid-body), then close
    corrupt         send the real status, headers and length, but with the
                    body byte at offset `after_bytes` inverted (content damaged
                    in transit, which only a client that checks md5Checksum
                    notices)
    short_ack       resumable chunk: accept the chunk but acknowledge only up
                    to the previous 256 KiB boundary of what was received
    false_removed   changes.list: report `file_id` (or any shared-drive item
                    if file_id is None) as removed although it still exists;
                    omit_file=True also leaves `file` out of the entry

Rules are evaluated in insertion order; the first rule that fires wins.
"""

from __future__ import annotations

import itertools
import re
import threading
import time
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional

ACTIONS = {"error", "drop", "drop_request", "truncate", "delay", "hold", "hold_reply", "short_ack", "false_removed",
           "corrupt", "stall"}


@dataclass
class FaultRule:
    action: str
    method: Optional[str] = None
    path: Optional[str] = None  # regex, searched against the URL path
    query: Dict[str, str] = field(default_factory=dict)
    nth: int = 1
    times: Optional[int] = 1
    # error
    preset: Optional[str] = None
    status: Optional[int] = None
    reason: Optional[str] = None
    message: Optional[str] = None
    retry_after: Optional[float] = None
    raw_body: Optional[str] = None
    content_type: Optional[str] = None
    # drop_request / truncate / corrupt / stall
    after_bytes: int = 0
    persist_bytes: int = 0
    # delay / stall
    seconds: float = 0.0
    # false_removed
    file_id: Optional[str] = None
    # With includeCorpusRemovals=true the false entry normally still carries
    # `file` (trashed=false). omit_file drops it, so a client must do its own
    # verifying files.get instead of reading the attached resource.
    omit_file: bool = False
    # bookkeeping
    id: int = 0
    matched: int = 0
    fired: int = 0
    # holds (hold, hold_reply): how many requests wait in one right now, and
    # how many holds ended by release() and how many by their time running out
    holding: int = 0
    released_holds: int = 0
    expired_holds: int = 0
    # when each hold ended (time.monotonic()), in the order they ended
    hold_ended: List[float] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.action not in ACTIONS:
            raise ValueError(f"unknown fault action {self.action!r}; known: {sorted(ACTIONS)}")
        if self.action == "error" and self.raw_body is not None and self.preset:
            raise ValueError("raw_body needs status, not preset")
        if self.action == "error" and not self.preset and not self.status:
            raise ValueError("error fault needs preset or status")
        self._path_re = re.compile(self.path) if self.path else None
        self._released = threading.Event()  # not a field: asdict() leaves it out
        self._hold_lock = threading.Lock()

    def matches(self, method: str, path: str, query: Dict[str, List[str]]) -> bool:
        if self.method and self.method.upper() != method.upper():
            return False
        if self._path_re and not self._path_re.search(path):
            return False
        for k, v in self.query.items():
            vals = query.get(k)
            if not vals or (v is not None and v != "*" and str(v) not in vals):
                return False
        return True

    def release(self) -> None:
        """End every `hold` of this rule, now and for requests that match later."""
        self._released.set()

    def hold(self) -> None:
        with self._hold_lock:
            self.holding += 1
        released = self._released.wait(self.seconds or 60.0)
        with self._hold_lock:
            self.holding -= 1
            self.hold_ended.append(time.monotonic())
            if released:
                self.released_holds += 1
            else:
                self.expired_holds += 1

    def exhausted(self) -> bool:
        return self.times is not None and self.fired >= self.times

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        return d


class FaultInjector:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rules: List[FaultRule] = []
        # Every rule ever added, removed ones too: a request may still wait in
        # a removed hold, and release_all() ends it.
        self._added: List[FaultRule] = []
        self._ids = itertools.count(1)

    def add(self, rule: Optional[FaultRule] = None, **kw: Any) -> FaultRule:
        if rule is None:
            rule = FaultRule(**kw)
        with self._lock:
            rule.id = next(self._ids)
            self._rules.append(rule)
            self._added.append(rule)
        return rule

    def release_all(self) -> None:
        """End every hold of every rule added so far, removed ones too (the
        fake Drive stops: no request stays held after a test that failed
        before it released its hold)."""
        with self._lock:
            rules = list(self._added)
        for rule in rules:
            rule.release()

    def remove(self, rule_id: int) -> None:
        with self._lock:
            self._rules = [r for r in self._rules if r.id != rule_id]

    def clear(self) -> None:
        with self._lock:
            self._rules.clear()

    def rules(self) -> List[FaultRule]:
        with self._lock:
            return list(self._rules)

    def pick(self, method: str, path: str, query: Dict[str, List[str]], actions: set) -> Optional[FaultRule]:
        """Count matches for rules with an action in `actions`; return the
        first one that fires on this request."""
        with self._lock:
            chosen = None
            for r in self._rules:
                if r.action not in actions or r.exhausted():
                    continue
                if not r.matches(method, path, query):
                    continue
                r.matched += 1
                if chosen is None and r.matched >= r.nth:
                    r.fired += 1
                    chosen = r
            return chosen

    def false_removed(self, file_id: str, is_shared_drive_item: bool) -> Optional[FaultRule]:
        with self._lock:
            for r in self._rules:
                if r.action != "false_removed" or r.exhausted():
                    continue
                if r.file_id is not None and r.file_id != file_id:
                    continue
                if r.file_id is None and not is_shared_drive_item:
                    continue
                r.matched += 1
                if r.matched >= r.nth:
                    r.fired += 1
                    return r
            return None

    # Convenience constructors -------------------------------------------------

    def error(self, preset: str, *, method: Optional[str] = None, path: Optional[str] = None,
              nth: int = 1, times: Optional[int] = 1, retry_after: Optional[float] = None,
              query: Optional[Dict[str, str]] = None) -> FaultRule:
        return self.add(action="error", preset=preset, method=method, path=path, nth=nth,
                        times=times, retry_after=retry_after, query=query or {})

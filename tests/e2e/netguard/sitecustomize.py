"""Network guard for subprocesses started by the e2e harness.

The harness puts this directory first on PYTHONPATH, so Python imports it at
startup in every child process (the daemon included). It refuses any DNS
lookup or socket connection to a non-loopback address, whatever HTTP library
the child uses, so nothing started by a test can reach real Google.

Set YAGDS_TEST_NETGUARD=0 to disable it, for example to debug the guard
itself.
"""

import ipaddress
import os
import socket

if os.environ.get("YAGDS_TEST_NETGUARD", "1") != "0":
    _LOCAL_NAMES = {"localhost", "localhost.localdomain", "ip6-localhost", ""}

    def _is_local(host):
        if host is None:
            return True
        if isinstance(host, bytes):
            host = host.decode("ascii", "replace")
        host = str(host).strip("[]")
        if host in _LOCAL_NAMES:
            return True
        try:
            return ipaddress.ip_address(host.split("%")[0]).is_loopback
        except ValueError:
            return False

    _real_getaddrinfo = socket.getaddrinfo
    _real_connect = socket.socket.connect
    _real_connect_ex = socket.socket.connect_ex

    def _getaddrinfo(host, *a, **kw):
        if not _is_local(host):
            raise OSError(f"netguard: blocked non-loopback lookup of {host!r}")
        return _real_getaddrinfo(host, *a, **kw)

    def _check(sock, address):
        if sock.family in (socket.AF_INET, socket.AF_INET6):
            host = address[0] if isinstance(address, tuple) else address
            if not _is_local(host):
                raise OSError(f"netguard: blocked non-loopback connection to {address!r}")

    def _connect(self, address):
        _check(self, address)
        return _real_connect(self, address)

    def _connect_ex(self, address):
        _check(self, address)
        return _real_connect_ex(self, address)

    socket.getaddrinfo = _getaddrinfo
    socket.socket.connect = _connect
    socket.socket.connect_ex = _connect_ex

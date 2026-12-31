"""The head's end of the TLS path to the HTTP agents of the workers.

Ray's dashboard on the head talks plain HTTP, with the cluster token, to two agents on each worker: the job agent (the logs of
a job whose driver runs there) and the runtime-env agent. The shim sends these connections to this relay on 127.0.0.1. It
reads the worker's address from the `Host` header and goes on with mutual TLS to the relay in the worker's bootstrap.

The shim knows the agents from the routes file: first `<pid of this process> <port of this relay>`, then one `<ip> <port>` for
each agent. It does not touch the connections of this process. A route stays after its worker ends: a late connection then
fails here, and does not go out in the clear. `up` makes the file before Ray starts: without it, the shim refuses connections."""
import logging
import os
import socket
import ssl
import threading
import time
from pathlib import Path

from .worker.bootstrap import pipe

log = logging.getLogger(__name__)

TIMEOUT_S = 10  # for the request head, the connect and the TLS handshake
MAX_REQUEST_HEAD_BYTES = 1 << 16


class AgentRelay:
    def __init__(self, routes_path, ca_cert_pem, head_cert_path, head_key_path):
        self._routes_path = Path(routes_path)
        self._ctx = ssl.create_default_context(cadata=ca_cert_pem.decode())
        self._ctx.load_cert_chain(head_cert_path, head_key_path)
        self._routes, self._lock = set(), threading.Lock()
        self._listener = socket.create_server(("127.0.0.1", 0))

    def start(self):
        self._write()
        threading.Thread(target=self._accept, name="agent-relay", daemon=True).start()

    def stop(self):
        self._listener.close()

    def add_worker(self, ip, ports, agent_ports):
        """Before the worker starts Ray. `ports`: all ports of the worker. An agent port of an ended worker can now be a gRPC port."""
        with self._lock:
            self._routes = {(i, p) for i, p in self._routes if i != ip or p not in ports} | {(ip, p) for p in agent_ports}
            self._write()

    def _write(self):
        tmp = self._routes_path.with_suffix(".tmp")
        tmp.write_text("".join(f"{a} {b}\n" for a, b in [(os.getpid(), self._listener.getsockname()[1]), *sorted(self._routes)]))
        tmp.replace(self._routes_path)

    def _accept(self):
        while True:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                if self._listener.fileno() == -1:  # stop()
                    return
                time.sleep(0.1)  # no free file descriptor
                continue
            try:
                threading.Thread(target=self._relay, args=(conn,), daemon=True).start()
            except RuntimeError:  # the process limit
                conn.close()

    def _relay(self, conn):
        with conn:
            try:
                conn.settimeout(TIMEOUT_S)
                head = b""
                while b"\r\n\r\n" not in head:
                    data = conn.recv(65536)
                    if not data or len(head) > MAX_REQUEST_HEAD_BYTES:
                        return
                    head += data
                hosts = [line[5:].strip() for line in head.split(b"\r\n\r\n")[0].split(b"\r\n") if line[:5].lower() == b"host:"]
                ip, _, port = hosts[0].decode().rpartition(":") if len(hosts) == 1 else ("", "", "0")
                if (ip, int(port)) not in self._routes:
                    return
                with socket.create_connection((ip, int(port)), timeout=TIMEOUT_S) as raw, \
                        self._ctx.wrap_socket(raw, server_hostname=ip) as tls:
                    tls.sendall(head)
                    pipe(conn, tls)
            except (OSError, ValueError) as e:
                log.info("agent relay: %s", type(e).__name__)

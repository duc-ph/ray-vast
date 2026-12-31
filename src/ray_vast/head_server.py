"""Head server: enrollment, heartbeat and reports. Runs as threads inside the provider.

Port A is plain TLS (no client cert); port B is mTLS with a client cert from the cluster CA. The TLS handshake runs
in the request thread with a timeout, so one stalled client cannot block the accept loop.
Nothing secret is logged: not the join token, the cluster token, the node key or the `/enroll` answer.
"""
import base64
import hashlib
import hmac
import http.server
import json
import logging
import socket
import ssl
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from . import pki
from .agent_relay import AgentRelay
from .config import MIN_DIRECT_PORTS
from .vast_api import IDENTITY_PORTS

log = logging.getLogger(__name__)

HANDSHAKE_TIMEOUT_S = 10
REQUEST_TIMEOUT_S = 30  # for each read
CONNECTION_TIMEOUT_S = 60  # from accept to close
# For each source IP and port. The workers behind one NAT IP share it: a worker has one request at a time (a heartbeat
# each 30 s, given up after 10 s).
MAX_CONNECTIONS_PER_IP = 32
MAX_BODY_BYTES = 1 << 20
PORT_CHECK_TIMEOUT_S = 5
SECURITY_CHECKS = ("no_net_raw_admin", "own_netns", "shm_empty")
# The process-limit warning of a worker: at most once a minute while its refused forks rise, else at most once in 5 min.
PROCESS_LIMIT_REFUSALS_WARNING_S = 60
PROCESS_LIMIT_WARNING_S = 300
PROCESS_LIMIT_DOCS_URL = "https://duc-ph.github.io/ray-vast/how-to/troubleshoot/#a-worker-is-at-its-process-limit"


def _clip(text):
    """At most about 200 characters: the start and the end (the error line of a traceback is the last one)."""
    text = str(text)
    return repr(text if len(text) <= 200 else text[:80] + " ... " + text[-115:])


class _TlsServer(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, handler, ctx, head, role):
        self.ctx, self.head, self.role = ctx, head, role
        self._open_lock = threading.Lock()
        self._open = {}  # accepted socket -> [source IP, deadline, the socket to shut down at the deadline]
        super().__init__(address, handler)

    def verify_request(self, request, client_address):
        """In the accept loop, before the thread and the TLS handshake. False closes the connection."""
        with self._open_lock:
            if sum(ip == client_address[0] for ip, _, _ in self._open.values()) >= MAX_CONNECTIONS_PER_IP:
                return False
            self._open[request] = [client_address[0], time.monotonic() + CONNECTION_TIMEOUT_S, request]
            return True

    def shutdown_request(self, request):
        """The end of each connection, also of a refused one and of one whose thread did not start."""
        with self._open_lock:  # so that `service_actions` never uses a closed file descriptor
            conn = self._open.pop(request, None)
            if conn:
                conn[2].close()
        super().shutdown_request(request)

    def service_actions(self):
        """In the accept loop, at least every 0.5 s: end the connections that are over their deadline."""
        now = time.monotonic()
        with self._open_lock:
            for conn in self._open.values():
                ip, deadline, sock = conn
                if now < deadline:
                    continue
                conn[1] = float("inf")  # once
                log.warning("closing a connection from %s on port %s: open for %d s", ip, self.role, CONNECTION_TIMEOUT_S)
                try:
                    # Its thread then sees the end of the stream and frees the socket. Not SSLSocket.shutdown: that one
                    # drops the TLS layer first, and the thread could then send an answer in plain text.
                    socket.socket.shutdown(sock, socket.SHUT_RDWR)
                except OSError:
                    pass  # closed already

    def finish_request(self, request, client_address):
        request.settimeout(HANDSHAKE_TIMEOUT_S)
        try:
            tls = self.ctx.wrap_socket(request, server_side=True, do_handshake_on_connect=False)
            with self._open_lock:
                self._open[request][2] = tls  # wrap_socket took the file descriptor out of `request`
            tls.do_handshake()
        except OSError as e:  # ssl.SSLError is one too
            log.info("TLS handshake failed on port %s from %s: %s", self.role, client_address[0], type(e).__name__)
            return
        try:
            self.RequestHandlerClass(tls, client_address, self)
        except OSError as e:
            log.info("request on port %s from %s ended early: %s", self.role, client_address[0], type(e).__name__)


class _Handler(http.server.BaseHTTPRequestHandler):
    timeout = REQUEST_TIMEOUT_S

    def log_message(self, *args):
        pass

    def _send(self, status, body, content_type="application/json"):
        if not isinstance(body, bytes):
            body = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        head = self.server.head
        if self.server.role == "A" and self.path == "/ca.pem":
            self._send(200, head.ca_cert_pem, "application/x-pem-file")
        elif self.server.role == "A" and self.path == "/bootstrap":
            self._send(200, head.bootstrap_bytes, "text/x-python")
        else:
            self._send(404, {"reason": "not found"})

    def do_POST(self):
        head = self.server.head
        route = (self.server.role, self.path)
        if route not in {("A", "/enroll"), ("A", "/report"), ("B", "/heartbeat"), ("B", "/report")}:
            return self._send(404, {"reason": "not found"})
        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 0 <= length <= MAX_BODY_BYTES:
                raise ValueError("body size")
            body = json.loads(self.rfile.read(length))
            if not isinstance(body, dict):
                raise ValueError("body type")  # noqa: TRY004 - the except below answers 400 to a ValueError
        except (ValueError, OSError):
            return self._send(400, {"reason": "bad request"})
        try:
            if route == ("A", "/enroll"):
                status, answer = head.enroll(body, self.client_address[0])
            elif route == ("A", "/report"):
                status, answer = head.report_before_enrollment(body, self.client_address[0])
            else:
                status, answer = head.worker_request(self.path, body, self.connection.getpeercert())
        except Exception as e:  # noqa: BLE001 - the answer and the log carry only the type: a message may hold a secret
            log.error("request %s failed: %s", self.path, type(e).__name__)
            status, answer = 500, {"reason": "internal error"}
        self._send(status, answer)


class HeadServer:
    """`end(cand, reason, block_kind=None)` is the provider's one ending path: the head server ends a
    candidate or worker only through it, and makes no vast or AWS call of its own. Call it without `state.lock`."""

    def __init__(self, state, end, ca_cert_pem, ca_key_pem, head_cert_path, head_key_path, token, shim_bytes,
                 bootstrap_bytes, head_ip, port_a, port_b, cluster, metrics, routes_path,
                 clock=time.time):
        self.state, self.end, self.clock = state, end, clock
        self.ca_cert_pem, self.ca_key_pem, self.token = ca_cert_pem, ca_key_pem, token
        self.shim_bytes, self.bootstrap_bytes = shim_bytes, bootstrap_bytes
        self.head_ip, self.cluster, self.metrics = head_ip, cluster, metrics
        self.bootstrap_sha256 = hashlib.sha256(bootstrap_bytes).hexdigest()
        self.port_a, self.port_b = port_a, port_b
        self._head_cert_path, self._head_key_path = head_cert_path, head_key_path
        self._servers = []
        self._agent_relay = AgentRelay(routes_path, ca_cert_pem, head_cert_path, head_key_path)

    def start(self):
        self._agent_relay.start()
        ctx_a = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx_a.load_cert_chain(self._head_cert_path, self._head_key_path)
        ctx_b = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx_b.load_cert_chain(self._head_cert_path, self._head_key_path)
        ctx_b.verify_mode = ssl.CERT_REQUIRED
        ctx_b.load_verify_locations(cadata=self.ca_cert_pem.decode())
        for role, port, ctx in (("A", self.port_a, ctx_a), ("B", self.port_b, ctx_b)):
            server = _TlsServer(("0.0.0.0", port), _Handler, ctx, self, role)
            threading.Thread(target=server.serve_forever, name=f"head-server-{role}", daemon=True).start()
            self._servers.append(server)

    def stop(self):
        for server in self._servers:
            server.shutdown()
            server.server_close()
        self._servers = []
        self._agent_relay.stop()

    def enroll(self, body, source_ip):
        """Return (status, answer) for POST /enroll. The checks run in a fixed order. No vast call."""
        state = self.state
        try:
            instance_id = int(body["instance_id"])
            checks = body["checks"]
            ports = {int(k): int(v) for k, v in body["ports"].items()}
            cpu_count, gpu_count, cpu_quota = int(body["cpu_count"]), int(body["gpu_count"]), body["cpu_quota"]
            hairpin = body["hairpin"]
            if not isinstance(checks, dict) or type(hairpin) is not bool:
                raise ValueError("types")
            if cpu_quota is not None and (type(cpu_quota) not in (int, float) or not 0 < cpu_quota <= 4096):
                raise ValueError("cpu_quota")  # type(): a bool is not a quota
            # The worker has the identity ports that the provider rented: 70000 up, at least MIN_DIRECT_PORTS of them.
            if sorted(ports) != list(IDENTITY_PORTS[:max(len(ports), MIN_DIRECT_PORTS)]) \
                    or not all(0 < p < 65536 for p in ports.values()):
                raise ValueError("ports")
            if len(set(ports.values())) != len(ports) or not 1 <= cpu_count <= 4096 or not 0 <= gpu_count <= 64:
                raise ValueError("values")
        except (KeyError, TypeError, ValueError, AttributeError):
            return 400, {"reason": "bad request"}
        join_token = body.get("join_token")

        with state.lock:
            cand = state.candidates.get(instance_id)
            reason = None
            if cand is None:
                reason = "not a candidate"
            elif instance_id in state.enrolled:
                reason = "already enrolled"
            elif cand.public_ip is None:
                log.info("enroll of instance %s from %s: not seen running yet, asking it to retry", instance_id,
                         source_ip)
                return 503, {"reason": "the head has not seen this instance running yet, retry"}
            elif cand.public_ip != source_ip:
                reason = "source IP does not match the instance public IP"
            elif not (isinstance(join_token, str) and join_token and cand.join_token
                      and hmac.compare_digest(join_token.encode(), cand.join_token.encode())):
                reason = "join token is not valid for this instance"
        if reason:
            # No destroy here: this request may come from someone who only knows the ID (and shares the IP).
            log.warning("enroll refused for instance %s from %s: %s", instance_id, source_ip, reason)
            return 403, {"reason": reason}
        log.info("enroll request: instance %s, machine %s, ip %s", instance_id, cand.machine_id, source_ip)

        failed = [name for name in (*SECURITY_CHECKS, "egress_ip_ok") if checks.get(name) is not True]
        if failed:
            reason = f"worker checks failed: {', '.join(failed)} ({_clip(checks.get('details', ''))})"
            self.end(cand, reason, "security" if set(failed) & set(SECURITY_CHECKS) else "network")
            return 403, {"reason": reason}

        # GPU is exact. Fewer GPUs is a broken host; more can be another tenant's GPUs.
        # Ray gets the declared CPU, so the container needs at least 90% of it: the cores are the smaller of the
        # affinity and the quota (vast gives a quota of 0.96 x the offer's cpu_cores_effective).
        cores = cpu_count if cpu_quota is None else min(cpu_count, cpu_quota)
        reason = None
        if gpu_count != cand.gpus:
            reason = f"GPU count: the container has {gpu_count}, the node type declares {cand.gpus}"
        elif cores < 0.9 * cand.cpus:
            reason = f"CPU: the container has {cores:g} cores, the node type declares {cand.cpus} (at least 90% needed)"
        if reason:
            self.end(cand, reason, "security")
            return 403, {"reason": reason}

        with ThreadPoolExecutor(max_workers=len(ports)) as pool:
            def reachable(port):
                try:
                    socket.create_connection((cand.public_ip, port), timeout=PORT_CHECK_TIMEOUT_S).close()
                    return True
                except OSError:
                    return False
            unreachable = sorted(p for p, ok in zip(ports.values(), pool.map(reachable, ports.values())) if not ok)
        if unreachable:
            reason = f"port check failed: {len(unreachable)} of {len(ports)} ports unreachable"
            self.end(cand, reason, "network")
            return 403, {"reason": reason}

        # The cert comes before the slot is taken, so a failure here leaves nothing half-enrolled.
        cert_pem, key_pem = pki.make_leaf(self.ca_cert_pem, self.ca_key_pem, cand.public_ip, instance_id=instance_id)
        # Two workers on one public IP each have their own network namespace. One reaches the other only through hairpin
        # NAT on that IP (the shim sends a connection to the other's port to the public IP). So an IP where a worker
        # found no hairpin takes one worker only. The check and the slot claim are in one locked section: two
        # candidates on one IP that enroll at the same time cannot both pass.
        slot = hairpin_refusal = None
        with state.lock:
            if instance_id in state.enrolled or instance_id not in state.candidates:
                return 403, {"reason": "already enrolled"}  # a parallel request won; keep the instance
            if not hairpin:
                state.no_hairpin_ips.add(cand.public_ip)
            if state.no_hairpin_ip_has_worker(cand.public_ip):
                hairpin_refusal = (f"no hairpin NAT on public IP {cand.public_ip}, and a worker is already on it: "
                                   "workers on one IP could not reach each other")
            else:
                wanted = state.slots.get(cand.slot_id)
                if wanted is not None and wanted.instance_id is None:
                    slot = wanted
                else:
                    slot = next((s for s in state.slots.values()
                                 if s.node_type == cand.node_type and s.instance_id is None), None)
                if slot is not None:
                    state.mark_enrolled(instance_id)
                    cand.enrolled_at = self.clock()
                    slot.instance_id, slot.status = instance_id, "setting-up"
                    cand.join_token = None  # one enrollment only
                    state.slot_enrolled(slot.node_type)
        if hairpin_refusal:
            # No block: the host is good for one worker. The provider does not rent on this IP again while it is in use.
            log.warning("enroll refused for instance %s from %s: %s", instance_id, source_ip, hairpin_refusal)
            self.end(cand, hairpin_refusal)
            return 403, {"reason": hairpin_refusal}
        if slot is None:
            self.end(cand, "no free slot")
            return 403, {"reason": "no free slot"}

        self._agent_relay.add_worker(cand.public_ip, ports.values(), [ports[70004], ports[70005]])
        log.info("enrolled instance %s (machine %s, ip %s) into %s", instance_id, cand.machine_id, cand.public_ip,
                 slot.id)
        return 200, {
            "slot_id": slot.id,
            "node_type": slot.node_type,
            "cert_pem": cert_pem.decode(),
            "key_pem": key_pem.decode(),
            "token": self.token,
            "shim_b64": base64.b64encode(self.shim_bytes).decode(),
            "gcs_address": f"{self.head_ip}:6379",
            "num_cpus": cand.cpus,  # `ray start --num-cpus`
            "metrics": self.metrics,  # Prometheus on the head reads the metrics port of the worker
        }

    def report_before_enrollment(self, body, source_ip):
        """Port A report. It only gets logged: a report causes no action, so it carries no proof. The text is clipped
        and quoted, and marked as unverified."""
        log.warning("unverified report from %s: instance %s kind %s reason %s", source_ip, _clip(body.get("instance_id")),
                    _clip(body.get("kind")), _clip(body.get("reason")))
        return 200, {}

    def worker_request(self, path, body, peer_cert):
        """Port B: /heartbeat and /report. The client cert must carry the enrolled public IP of the claimed worker."""
        try:
            instance_id = int(body["instance_id"])
        except (KeyError, TypeError, ValueError):
            return 400, {"reason": "bad request"}
        with self.state.lock:
            cand = self.state.candidates.get(instance_id)
            enrolled = instance_id in self.state.enrolled
        san = (peer_cert or {}).get("subjectAltName", ())
        if (cand is None or not enrolled or ("IP Address", cand.public_ip) not in san
                or ("URI", f"rayvast:instance/{instance_id}") not in san):
            log.warning("port B request %s refused for instance %s", path, instance_id)
            return 403, {"reason": "unknown"}
        if path == "/heartbeat":
            now = self.clock()
            # The status fields are optional (a heartbeat without them, or with bad values, is still a heartbeat).
            status = {k: body.get(k) for k in ("pids_current", "pids_max", "pids_refused", "ports_in_use", "ports_total")}
            status = {k: v if type(v) is int else None for k, v in status.items()}  # type(): a bool is not a count
            with self.state.lock:
                cand.last_heartbeat = now
                refused = status["pids_refused"]
                refused_before = cand.limit_warned_refused
                since_warning = None if cand.limit_warned_at is None else now - cand.limit_warned_at
                refusals_rose = refused is not None and refused > refused_before
                ports_all_used = (status["ports_total"] is not None and status["ports_in_use"] is not None
                                  and status["ports_in_use"] >= status["ports_total"])
                pids_near_limit = (status["pids_max"] is not None and status["pids_current"] is not None
                                   and status["pids_current"] > 0.9 * status["pids_max"])
                log_warning = (
                    (refusals_rose and (since_warning is None or since_warning >= PROCESS_LIMIT_REFUSALS_WARNING_S))
                    or ((ports_all_used or pids_near_limit)
                        and (since_warning is None or since_warning >= PROCESS_LIMIT_WARNING_S)))
                if log_warning:
                    cand.limit_warned_at = now
                    if refused is not None:
                        cand.limit_warned_refused = refused
                slot_id = next((s.id for s in self.state.slots.values() if s.instance_id == instance_id), cand.slot_id)
            if log_warning:
                log.warning(
                    "worker %s (instance %s, ip %s) is at its process limit: %s refused forks/threads (+%s), "
                    "pids %s of %s, worker ports in use %s of %s. Ray work on this worker can queue, hang or fail. "
                    "See %s", slot_id, instance_id, cand.public_ip, refused,
                    refused - refused_before if refusals_rose else 0, status["pids_current"], status["pids_max"],
                    status["ports_in_use"], status["ports_total"], PROCESS_LIMIT_DOCS_URL)
        elif body.get("kind") == "token_check" and body.get("ok") is not True:
            self.end(cand, "token check failed: " + str(body.get("reason", ""))[:200], "early end")
        elif body.get("kind") == "destroy":
            log.warning("worker %s asks to be destroyed: %s", instance_id, _clip(body.get("reason")))
        return 200, {}

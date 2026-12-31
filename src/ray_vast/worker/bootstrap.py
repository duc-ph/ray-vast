"""PID 1 on a worker: host checks, enrollment, Ray start, watchdog. Python stdlib only.

The bootloader downloads this file from the head and runs it. Rules for this file:
- It never ends without a destroy of its vast instance (`destroy`).
- Secrets (CONTAINER_API_KEY, the join token, the cluster token, the node key) are never printed and never put in an
  error message. CONTAINER_API_KEY never leaves this instance: only vast sees it, in our own DELETE.
"""
import base64
import hashlib
import http.client
import json
import os
import selectors
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request
from types import SimpleNamespace

NET_ERRORS = (OSError, http.client.HTTPException)  # OSError covers URLError, SSLError and timeouts
RAYVAST_DIR = os.environ.get("RAYVAST_DIR", "/tmp/rayvast")  # the override is for tests only
CGROUP_DIR = os.environ.get("RAYVAST_CGROUP_DIR", "/sys/fs/cgroup")  # the override is for tests only
# The container's process limit (pids.max): Ray's gRPC pools are sized by these threads, not by the host cores, and the
# raylet starts at most this many worker processes at the same time. The worker port count follows from pids.max.
GRPC_THREADS = 4
STARTUP_CONCURRENCY = 8
# PIDS_RESERVE: threads of the fixed Ray processes and the bootstrap (about 160), plus STARTUP_CONCURRENCY starting worker
# processes (8 x 25; a process that finds no free port also starts before it exits), plus 40 of headroom.
PIDS_RESERVE = 400
# PIDS_PER_WORKER: threads of the heaviest common Ray worker process (a Serve replica: 50), plus 10 for the user's threads.
PIDS_PER_WORKER = 60
MIN_WORKER_PORTS = 4
LIBRARY_PORTS = 4  # worker ports that stay free for the processes that Ray's libraries start (Serve proxy, Data and Train helpers)
IDENTITY_PORT_IDS = range(70000, 70064)  # at most; vast maps the ones that the provider rented (VAST_TCP_PORT_*)
FIXED_PORTS = 6  # 70000-70005: the fixed Ray ports; the rest are worker ports
# Inode of the initial network namespace (new kernels, old kernels). A container with its own netns has another one.
HOST_NETNS_INODES = (0xEFFFFFF9, 0xF0000000)
ENROLL_DEADLINE_S = 600
DESTROY_REPORT_TIMEOUT_S = 10
DESTROY_RETRY_S = 5
CA_RETRY_S = 5
ENROLL_RETRY_S = 10
TOKEN_CHECK_TIMEOUT_S = 180
HAIRPIN_TIMEOUT_S = 5
HAIRPIN_READ_S = 1  # for each accepted connection: a silent one (a port scan) is closed after this
HEARTBEAT_INTERVAL_S = 30
HEARTBEAT_TIMEOUT_S = 300  # no successful heartbeat for this long: destroy (the head side has the same limit)
CALL_THREADS = {}  # url -> the thread of the last call to it (`call`); only the main thread calls `call`


AGENT_CONNECTIONS = 16  # at most, for each agent; each one takes a thread of the container's process limit
AGENT_TIMEOUT_S = 10


class Stop(Exception):
    """Raised by the signal handler; the message is the destroy reason."""


def log(message):
    print(f"bootstrap: {message}", flush=True)


def parse_capbnd(status_text):
    """Return the capability bounding set (int) from the text of /proc/<pid>/status.

    CapEff is empty for a non-root PID 1 whatever the container has; the bounding set shows what the container got.
    """
    for line in status_text.splitlines():
        if line.startswith("CapBnd:"):
            return int(line.split()[1], 16)
    raise ValueError("no CapBnd line")


def parse_cpu_max(text):
    """Return the CPU quota in cores from the text of a cgroup v2 `cpu.max` file, or None if there is no limit."""
    quota, period = text.split()
    return None if quota == "max" else int(quota) / int(period)


def worker_ports_and_soft_limit(cpus, pids_max, identity_ports):
    """Return (the number of worker ports that Ray gets, RAY_num_workers_soft_limit). `pids_max` is the
    container's process limit (pids.max), or None. `identity_ports` is the number of identity ports that vast maps.

    A worker process needs a free worker port, so the port count caps the registered worker processes. A process that
    finds no free port exits, and its task or actor waits: the worker queues work instead of a failed thread start.
    The raylet keeps idle worker processes up to the soft limit, and it never ends one to free a port. So the soft
    limit is at most half the ports: a job that needs a new kind of worker process (another runtime env) finds a port.
    """
    ports = identity_ports - FIXED_PORTS
    if pids_max is not None:
        ports = min(ports, max(MIN_WORKER_PORTS, (pids_max - PIDS_RESERVE) // PIDS_PER_WORKER))
    return ports, min(cpus, ports // 2)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect answer is returned as it is: the Authorization header must never go to another host."""

    def redirect_request(self, *args, **kwargs):
        return None


def count_gpus(dev_names):
    """Return the number of GPUs that the container can use, from the names in /dev.

    Each GPU is a device node `nvidia<N>`. Not /proc/driver/nvidia/gpus: it shows all the GPUs of the host.
    """
    return sum(1 for name in dev_names if name.startswith("nvidia") and name[6:].isdigit())


def call(url, ctx, body=None, method=None, headers=None, timeout=10):
    """One HTTP call. Return (status, body bytes). HTTP error statuses are returned, network errors are raised.

    `timeout` is a limit on the whole call (not only on each socket read), so a server that sends 1 byte per second
    cannot hold it: the call runs in a daemon thread, and a call that is not done in time raises TimeoutError.
    That thread can go on reading the trickle, and each thread counts against pids.max. So a URL has at most one call
    thread: while the last one still runs, a new call to the URL fails at once (the next heartbeat, for example).
    """
    previous = CALL_THREADS.get(url)
    if previous is not None and previous.is_alive():
        raise OSError("the last call to this URL has not ended yet")
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        url, data=data, method=method or ("POST" if data is not None else "GET"), headers=headers or {}
    )
    # No proxy: an image with http_proxy set must not send the head calls or the 127.0.0.1 token check through it.
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=ctx), NoRedirect
    )
    outcome = []

    def attempt():
        try:
            with opener.open(request, timeout=timeout) as response:
                outcome.append((response.status, response.read()))
        except urllib.error.HTTPError as e:
            outcome.append((e.code, e.read()))
        except BaseException as e:  # noqa: BLE001 - the caller gets it through `outcome`
            outcome.append(e)

    worker = threading.Thread(target=attempt, daemon=True)
    try:
        worker.start()
    except RuntimeError:  # "can't start new thread" (the container's pids limit): a failed call, not a fatal error
        raise OSError("cannot start a thread for the call") from None
    CALL_THREADS[url] = worker
    worker.join(timeout)
    if not outcome:
        raise TimeoutError(f"no complete answer within {timeout} s")
    if isinstance(outcome[0], BaseException):
        raise outcome[0]
    return outcome[0]


def on_signal(signum, frame):
    """Ignore all three signals from now on (a second one must not break the destroy), then stop the main flow."""
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, signal.SIG_IGN)
    raise Stop(f"received {signal.Signals(signum).name}")


def egress_ip(echo_urls):
    """Return the public IP that an echo service sees (the first URL that answers 200), or None."""
    for echo_url in echo_urls:
        try:
            status, answer = call(echo_url, None, timeout=5)
            if status == 200:
                return answer.decode().strip()
        except (*NET_ERRORS, UnicodeDecodeError):
            pass
    return None


def hairpin_ok(public_ip, port, listener, timeout, read_timeout):
    """True when a connection to (public_ip, port) reaches `listener`, our own listener of that port: hairpin NAT works.

    It sends a random nonce and accepts connections on `listener` until the nonce arrives or `timeout` ends. Another
    connection (a port scan) gets `read_timeout` to send the nonce, then it is closed.
    """
    nonce = os.urandom(16).hex().encode()
    deadline = time.monotonic() + timeout
    try:
        with socket.create_connection((public_ip, port), timeout=timeout) as probe:
            probe.sendall(nonce)
            while deadline - time.monotonic() > 0:
                listener.settimeout(max(deadline - time.monotonic(), 0.01))  # never negative: a ValueError
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(max(min(read_timeout, deadline - time.monotonic()), 0.01))
                    got = b""
                    try:
                        while len(got) < len(nonce) and (chunk := conn.recv(len(nonce) - len(got))):
                            got += chunk
                    except OSError:  # this connection sent nothing in time: accept the next one
                        pass
                    if got == nonce:
                        return True
    except OSError:  # no connection, or no nonce before the deadline
        pass
    finally:
        listener.settimeout(None)
    return False


def destroy(state, reason):
    """Report the reason to the head (best effort, at most 10 s), delete this vast instance, and wait. Never returns."""
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, signal.SIG_IGN)
    log(f"destroying this instance: {reason}")
    if state.report_ctx is not None:
        body = {"instance_id": state.instance_id, "kind": "destroy", "reason": reason[:2000]}
        # The token check report uses the same URL. If its call thread still runs, this call fails at once (`call`
        # allows one thread per URL). Accepted: the report is best effort, and the vast DELETE below has its own URL.
        try:
            call(state.report_url, state.report_ctx, body, timeout=DESTROY_REPORT_TIMEOUT_S)
        except Exception as e:  # noqa: BLE001 - the report is best effort; the delete must follow
            log(f"destroy report failed ({type(e).__name__})")
    while True:
        try:
            status, _ = call(
                f"{state.vast_api}/instances/{state.instance_id}/", None, method="DELETE",
                headers={"Authorization": f"Bearer {state.api_key}"}, timeout=30,
            )
            if status in (200, 404):
                break
            log(f"vast answered HTTP {status} to the delete; retrying")
        except Exception as e:  # noqa: BLE001 - nothing may end this loop but vast's answer; the message could hold a secret
            log(f"vast delete failed ({type(e).__name__}); retrying")
        time.sleep(DESTROY_RETRY_S / state.scale)
    log("vast accepted the delete; waiting for it to stop this container")
    while True:
        time.sleep(3600)


def pipe(a, b):
    """Copy bytes both ways until one side closes. One thread, because an SSLSocket is not safe for two."""
    with selectors.DefaultSelector() as selector:
        for sock in (a, b):
            sock.settimeout(None)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)  # no idle limit: a job can be silent for hours
            selector.register(sock, selectors.EVENT_READ, sock)
        while True:
            ready = [s for s in (a, b) if isinstance(s, ssl.SSLSocket) and s.pending()]
            for sock in ready or [key.data for key, _ in selector.select()]:
                sock.setblocking(False)  # readable can also mean a part of a TLS record, or no data at all (a session ticket)
                try:
                    data = sock.recv(65536)
                except (ssl.SSLWantReadError, BlockingIOError):
                    continue
                finally:
                    sock.setblocking(True)
                if not data:
                    return
                (b if sock is a else a).sendall(data)


def serve_agent(private_ip, port, head_ip, ctx):
    """The worker's end of agent_relay.py: Ray's HTTP agent listens on 127.0.0.1:port (the shim), this listens on the public
    side of the same port. It accepts only the head, by IP and by cert, and sends the bytes on to the agent."""
    listener = socket.create_server((private_ip, port))
    slots = threading.BoundedSemaphore(AGENT_CONNECTIONS)

    def relay(conn):
        try:
            with conn:
                conn.settimeout(AGENT_TIMEOUT_S)
                with ctx.wrap_socket(conn, server_side=True) as tls:
                    if ("IP Address", head_ip) in tls.getpeercert()["subjectAltName"]:
                        with socket.create_connection(("127.0.0.1", port), timeout=AGENT_TIMEOUT_S) as agent:
                            pipe(tls, agent)
        except OSError as e:
            log(f"agent relay: {type(e).__name__}")
        finally:
            slots.release()

    def accept():
        while True:
            try:
                conn, (ip, _) = listener.accept()
            except OSError:  # no free file descriptor
                time.sleep(0.1)
                continue
            if ip != head_ip or not slots.acquire(blocking=False):
                conn.close()
                continue
            try:
                threading.Thread(target=relay, args=(conn,), daemon=True).start()
            except RuntimeError:  # the process limit, which Ray can reach
                conn.close()
                slots.release()

    threading.Thread(target=accept, daemon=True).start()


def main():
    env = os.environ
    missing = [name for name in ("CONTAINER_ID", "CONTAINER_API_KEY") if not env.get(name)]
    if missing:
        # Without them this instance cannot destroy itself. PID 1 must not exit (vast would start the container again in
        # a loop), so it waits; the provider's time limits end the instance.
        log(f"{' and '.join(missing)} is not set; waiting for the provider to end this instance")
        while True:
            time.sleep(3600)
    state = SimpleNamespace(
        instance_id=int(env["CONTAINER_ID"]),
        api_key=env.pop("CONTAINER_API_KEY"),  # in memory only, only for our own DELETE; never sent to the head
        join_token=env.pop("RAYVAST_JOIN_TOKEN", ""),  # in memory only; sent only inside /enroll
        vast_api=env.get("RAYVAST_VAST_API", "https://console.vast.ai/api/v0").rstrip("/"),
        scale=float(env.get("RAYVAST_TIME_SCALE", "1")),
        report_url=None, report_ctx=None,
    )
    start = time.monotonic()

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, on_signal)
    try:
        head_ip = env["RAYVAST_HEAD_IP"]
        base_a = f"https://{head_ip}:{env['RAYVAST_PORT_A']}"
        base_b = f"https://{head_ip}:{env['RAYVAST_PORT_B']}"
        public_ip = env["PUBLIC_IPADDR"]

        # 1. Pin the CA: the unverified download is trusted only if its fingerprint matches the one in the env.
        unverified = ssl.create_default_context()
        unverified.check_hostname = False
        unverified.verify_mode = ssl.CERT_NONE
        while True:
            try:
                status, ca_pem = call(f"{base_a}/ca.pem", unverified, timeout=30)
                if status == 200:
                    break
                log(f"head answered HTTP {status} for /ca.pem")
            except NET_ERRORS as e:
                log(f"cannot fetch /ca.pem: {e}")
            if time.monotonic() - start > ENROLL_DEADLINE_S / state.scale:
                destroy(state, "no CA cert from the head before the enrollment deadline")
            time.sleep(CA_RETRY_S / state.scale)
        # Only a PEM with exactly one cert is accepted, and only the re-encoded DER of that cert is used afterwards:
        # some Python versions stop decoding at the first base64 padding, so extra certs would not be hashed.
        ca_text = ca_pem.decode()
        if ca_text.count("BEGIN CERTIFICATE") != 1:
            destroy(state, "the head's /ca.pem does not hold exactly one certificate")
        ca_der = ssl.PEM_cert_to_DER_cert(ca_text)
        if hashlib.sha256(ca_der).hexdigest() != env["RAYVAST_CA_SHA256"]:
            destroy(state, "CA cert fingerprint does not match RAYVAST_CA_SHA256")
        ca_pem = ssl.DER_cert_to_PEM_cert(ca_der).encode()
        ctx = ssl.create_default_context(cadata=ca_pem.decode())
        state.report_url, state.report_ctx = f"{base_a}/report", ctx

        # 2. Host checks. The head decides what a failed check means.
        public_egress_ip = egress_ip(("https://api.ipify.org", "https://ifconfig.me/ip"))
        with open("/proc/self/status") as f:
            cap_bnd = parse_capbnd(f.read())
        netns_inode = os.stat("/proc/self/ns/net").st_ino
        shm_entries = os.listdir("/dev/shm")
        checks = {
            "egress_ip_ok": public_egress_ip == public_ip,
            "no_net_raw_admin": cap_bnd & (3 << 12) == 0,  # NET_ADMIN is bit 12, NET_RAW is bit 13
            "own_netns": netns_inode not in HOST_NETNS_INODES,
            "shm_empty": not shm_entries,
        }
        checks["details"] = (
            f"egress_ip={public_egress_ip} public_ip={public_ip} cap_bnd={cap_bnd:x} netns_inode={netns_inode} "
            f"shm_entries={len(shm_entries)}"
        )
        if env.get("RAYVAST_SKIP_HOST_CHECKS") == "1":
            failed = sorted(k for k, v in checks.items() if v is False)
            checks.update(egress_ip_ok=True, no_net_raw_admin=True, own_netns=True, shm_empty=True)
            checks["details"] += f" SKIPPED (these failed: {failed})"
        log(f"host checks: {checks}")

        # 3. Open a listener on every host port, for the head's port check.
        ports = {str(p): int(env[f"VAST_TCP_PORT_{p}"]) for p in IDENTITY_PORT_IDS if f"VAST_TCP_PORT_{p}" in env}
        listeners = {}  # host port -> its listener
        for port in ports.values():
            listener = socket.socket()
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("0.0.0.0", port))
            listener.listen(16)
            listeners[port] = listener

        # 4. Hairpin check: does a connection to our own public IP reach us? Another worker can get the same public IP
        # (two containers on one host, or two hosts behind one NAT IP). Its shim sends a connection to one of our ports
        # to the public IP, so it reaches us only through hairpin NAT. The head decides what "no" means.
        # The first mapped identity port. A port map without 70000 still goes to /enroll: the head answers 400 (the body
        # check), and the worker destroys itself with "enrollment failed with HTTP 400".
        first_port = next(iter(ports.values()), None)
        hairpin = first_port is not None and hairpin_ok(public_ip, first_port, listeners[first_port],
                                                        HAIRPIN_TIMEOUT_S / state.scale, HAIRPIN_READ_S / state.scale)
        log(f"hairpin: {hairpin}")

        # 5. Enroll. The head checks the cores against the node type's CPU: the affinity count, and the cgroup CPU quota
        # (cores, None for no limit) from cgroup v2 `cpu.max`, else cgroup v1 `cpu/cpu.cfs_quota_us` and
        # `cpu/cpu.cfs_period_us` (microseconds; a quota of -1 is no limit).
        cgroup_version = "v2" if os.path.exists(f"{CGROUP_DIR}/cgroup.controllers") else "v1"
        cpu_count = len(os.sched_getaffinity(0))
        try:
            if cgroup_version == "v2":
                with open(f"{CGROUP_DIR}/cpu.max") as f:
                    quota_cores = parse_cpu_max(f.read())
            else:
                with open(f"{CGROUP_DIR}/cpu/cpu.cfs_quota_us") as f, open(f"{CGROUP_DIR}/cpu/cpu.cfs_period_us") as g:
                    quota, period = int(f.read()), int(g.read())
                quota_cores = quota / period if quota > 0 and period > 0 else None
        except (OSError, ValueError):
            quota_cores = None
        gpu_count = count_gpus(os.listdir("/dev"))
        enroll_body = {
            "instance_id": state.instance_id, "join_token": state.join_token, "checks": checks, "ports": ports,
            "cpu_count": cpu_count, "cpu_quota": quota_cores, "gpu_count": gpu_count, "hairpin": hairpin,
        }
        while True:
            try:
                status, answer = call(f"{base_a}/enroll", ctx, enroll_body, timeout=120)
                if status != 503:
                    break
                log("head answered 503 to /enroll; retrying")
            except NET_ERRORS as e:
                log(f"enroll call failed: {e}; retrying")
            if time.monotonic() - start > ENROLL_DEADLINE_S / state.scale:
                destroy(state, "not enrolled before the enrollment deadline")
            time.sleep(ENROLL_RETRY_S / state.scale)
        if status == 403:
            destroy(state, f"head refused enrollment: {json.loads(answer).get('reason')}")
        if status != 200:
            destroy(state, f"enrollment failed with HTTP {status}")
        answer = json.loads(answer)

        # 6. Write the files, close the listeners, start Ray.
        os.makedirs(RAYVAST_DIR, mode=0o700, exist_ok=True)
        os.chmod(RAYVAST_DIR, 0o700)
        files = {
            "ca.pem": ca_pem,  # the pinned bytes; the head sends the same
            "node.pem": answer["cert_pem"].encode(),
            "node.key": answer["key_pem"].encode(),
            "token": answer["token"].encode(),
            "librayvast_shim.so": base64.b64decode(answer["shim_b64"]),
        }
        for name, content in files.items():
            fd = os.open(f"{RAYVAST_DIR}/{name}", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "wb") as f:
                f.write(content)
        for listener in listeners.values():
            listener.close()
        node_ctx = ssl.create_default_context(cadata=ca_pem.decode())
        node_ctx.load_cert_chain(f"{RAYVAST_DIR}/node.pem", f"{RAYVAST_DIR}/node.key")
        state.report_url, state.report_ctx = f"{base_b}/report", node_ctx

        # The private IP is the interface address that routes to the head.
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        probe.connect((head_ip, int(env["RAYVAST_PORT_A"])))
        private_ip = probe.getsockname()[0]
        probe.close()
        agent_ports = [ports["70004"], ports["70005"]]
        agent_ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cadata=ca_pem.decode())
        agent_ctx.load_cert_chain(f"{RAYVAST_DIR}/node.pem", f"{RAYVAST_DIR}/node.key")
        agent_ctx.verify_mode = ssl.CERT_REQUIRED
        for port in agent_ports:
            serve_agent(private_ip, port, head_ip, agent_ctx)
        # The container's process limit (pids.max): cgroup v2 file, else cgroup v1 file. "max" (a ValueError) or no file: no limit.
        pids_dir = CGROUP_DIR if cgroup_version == "v2" else f"{CGROUP_DIR}/pids"
        try:
            with open(f"{pids_dir}/pids.max") as f:
                pids_max = int(f.read())
        except (OSError, ValueError):
            pids_max = None
        num_cpus = answer["num_cpus"]  # the node type's CPU; the head refused fewer than 90% of it in cores
        port_count, soft_limit = worker_ports_and_soft_limit(num_cpus, pids_max, len(ports))
        worker_ports = [ports[str(p)] for p in IDENTITY_PORT_IDS[FIXED_PORTS:FIXED_PORTS + port_count]]
        ray_cmd = [
            sys.executable, "-c", "from ray.scripts.scripts import main; main()", "start", "--block",
            f"--address={answer['gcs_address']}", f"--node-ip-address={public_ip}",
            f"--node-manager-port={ports['70000']}", f"--object-manager-port={ports['70001']}",
            f"--metrics-export-port={ports['70002']}", f"--dashboard-agent-grpc-port={ports['70003']}",
            f"--dashboard-agent-listen-port={ports['70004']}", f"--runtime-env-agent-port={ports['70005']}",
            f"--worker-port-list={','.join(map(str, worker_ports))}",
            f"--num-cpus={num_cpus}", f"--num-gpus={gpu_count}",  # the head refuses a count other than the node type's GPU
        ]
        ray_env = dict(
            env,
            RAY_CLOUD_INSTANCE_ID=str(answer["slot_id"]), RAY_NODE_TYPE_NAME=answer["node_type"],
            RAY_USE_TLS="1", RAY_TLS_SERVER_CERT=f"{RAYVAST_DIR}/node.pem",
            RAY_TLS_SERVER_KEY=f"{RAYVAST_DIR}/node.key", RAY_TLS_CA_CERT=f"{RAYVAST_DIR}/ca.pem",
            RAY_AUTH_MODE="token", RAY_AUTH_TOKEN_PATH=f"{RAYVAST_DIR}/token",
            LD_PRELOAD=f"{RAYVAST_DIR}/librayvast_shim.so",
            RAYVAST_PUBLIC_IP=public_ip, RAYVAST_PRIVATE_IP=private_ip,
            RAYVAST_LOCALHOST_PORTS=",".join(map(str, agent_ports)),
            RAYVAST_OWN_PORTS=",".join(map(str, ports.values())),
            RAY_num_workers_soft_limit=str(soft_limit),
            RAY_num_grpc_internal_threads=str(GRPC_THREADS),
            RAY_worker_maximum_startup_concurrency=str(STARTUP_CONCURRENCY),
        )
        if answer["metrics"]:
            # The metrics port has no TLS, so Prometheus does not send the token to it. Without the setting it needs the token.
            ray_env["RAY_AUTH_SKIP_METRICS"] = "1"
        ray = subprocess.Popen(ray_cmd, env=ray_env, stdin=subprocess.DEVNULL)
        log(f"enrolled as slot {answer['slot_id']}; started ray (pid {ray.pid}) with {num_cpus} cpus")
        log(f"limits: pids.max {pids_max or 'none'} (cgroup {cgroup_version}), cpus {num_cpus}, "
            f"processes at once {max(0, port_count - LIBRARY_PORTS)}, worker ports {len(worker_ports)}, soft limit {soft_limit}, "
            f"grpc threads {GRPC_THREADS}, startup concurrency {STARTUP_CONCURRENCY}")

        # 7. Watchdog: heartbeat, token check, reap children, destroy on any exit.
        heartbeat_interval = HEARTBEAT_INTERVAL_S / state.scale
        heartbeat_timeout = HEARTBEAT_TIMEOUT_S / state.scale
        last_ok = next_heartbeat = time.monotonic()
        token_deadline = last_ok + TOKEN_CHECK_TIMEOUT_S / state.scale
        token_result = None  # (ok, reason) once decided; any answer but 401 (also 503, no answer) is tried again
        token_reported = False
        while True:
            while True:
                try:
                    pid, wait_status = os.waitpid(-1, os.WNOHANG)
                except ChildProcessError:
                    break
                if pid == 0:
                    break
                if pid == ray.pid:
                    destroy(state, f"ray start exited with code {os.waitstatus_to_exitcode(wait_status)}")
            now = time.monotonic()

            if not token_reported:
                if token_result is None:
                    statuses = []
                    for port in agent_ports:
                        try:
                            statuses.append(call(f"http://127.0.0.1:{port}/", None, timeout=2)[0])
                        except NET_ERRORS:
                            statuses.append(None)
                    if statuses == [401, 401]:
                        token_result = (True, "agent ports answered 401 without a token")
                    elif now > token_deadline:
                        token_result = (False, f"agent ports answered {statuses} (not 401 twice) before the deadline")
                if token_result is not None:
                    try:
                        status, _ = call(
                            f"{base_b}/report", node_ctx,
                            {"instance_id": state.instance_id, "kind": "token_check", "ok": token_result[0],
                             "reason": token_result[1]},
                        )
                        token_reported = status == 200
                    except NET_ERRORS as e:
                        log(f"token check report failed: {e}")

            if now >= next_heartbeat:
                next_heartbeat = now + heartbeat_interval
                # Status for the head's process-limit warning. pids_refused: the forks and thread starts
                # that the process limit refused (`max N` in pids.events). ports_in_use: worker ports with a socket
                # (not CLOSE), from the kernel's socket tables (a Ray worker process listens on its port).
                beat = {"instance_id": state.instance_id, "pids_current": None, "pids_max": pids_max,
                        "pids_refused": None, "ports_in_use": None, "ports_total": len(worker_ports)}
                if pids_max is not None:
                    try:
                        with open(f"{pids_dir}/pids.current") as f:
                            beat["pids_current"] = int(f.read())
                        with open(f"{pids_dir}/pids.events") as f:
                            for line in f.read().splitlines():  # cgroup v2 can also have a `max.imposed` line
                                key, _, value = line.partition(" ")
                                if key == "max":
                                    beat["pids_refused"] = int(value)
                                    break
                    except (OSError, ValueError):
                        pass
                # The identity ports are in the kernel's ephemeral range, so an outbound connection can also take a
                # worker port as its local port. Every socket on a worker port counts, except CLOSE (07). The TIME_WAIT
                # (06) of an outbound connection also blocks a new listener on that port, even with SO_REUSEADDR.
                try:
                    taken = set()
                    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
                        try:
                            with open(table) as f:
                                rows = f.read().splitlines()[1:]
                        except FileNotFoundError:  # a host without IPv6 has no tcp6
                            continue
                        for row in rows:
                            fields = row.split()
                            if fields[3] != "07":
                                taken.add(int(fields[1].rsplit(":", 1)[1], 16))
                    beat["ports_in_use"] = len(taken & set(worker_ports))
                except (OSError, ValueError, IndexError):
                    pass
                try:
                    status, _ = call(f"{base_b}/heartbeat", node_ctx, beat)
                    if status == 200:
                        last_ok = now
                    elif status == 403:
                        destroy(state, "head refused the heartbeat (403)")
                    else:
                        log(f"heartbeat answered HTTP {status}")
                except NET_ERRORS as e:
                    log(f"heartbeat failed: {e}")
            if now - last_ok > heartbeat_timeout:
                destroy(state, f"no successful heartbeat for {heartbeat_timeout * state.scale:.0f} s")
            time.sleep(1)
    except Stop as e:
        destroy(state, str(e))
    except Exception:  # noqa: BLE001 - any error must end in the destroy of this instance
        destroy(state, f"unexpected error:\n{traceback.format_exc()}")


if __name__ == "__main__":
    main()

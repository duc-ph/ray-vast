"""The TLS path from the head to an HTTP agent of a worker: agent_relay.py on the head, `serve_agent` in the worker's bootstrap.

The worker's address is 127.0.0.2 and the agent listens on 127.0.0.1, both on the same port, as on a real worker."""
import http.client
import http.server
import resource
import socket
import ssl
import threading
import time
from types import SimpleNamespace

import pytest

from ray_vast import pki
from ray_vast.agent_relay import AgentRelay
from ray_vast.worker import bootstrap

HEAD, WORKER = "127.0.0.1", "127.0.0.2"


class Agent(http.server.BaseHTTPRequestHandler):
    """Answers with the token and the body that it got, in two parts: the second one waits for `more`."""

    protocol_version = "HTTP/1.1"

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.tokens.append(self.headers["Authorization"])
        self.send_response(200)
        self.send_header("Content-Length", str(len(body) + 4))
        self.end_headers()
        self.wfile.write(body)
        self.server.more.wait(10)
        self.wfile.write(b"more")

    def log_message(self, *args):
        pass


@pytest.fixture
def world(tmp_path):
    ca, ca_key = pki.make_ca()

    def cert(name, ip, **kwargs):
        pem, key = pki.make_leaf(ca, ca_key, ip, **kwargs)
        (tmp_path / f"{name}.pem").write_bytes(pem)
        (tmp_path / f"{name}.key").write_bytes(key)
        return tmp_path / f"{name}.pem", tmp_path / f"{name}.key"

    def serve_worker(cert_ip=WORKER, head_ip=HEAD):
        ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cadata=ca.decode())
        ctx.load_cert_chain(*cert("worker", cert_ip, instance_id=1))
        ctx.verify_mode = ssl.CERT_REQUIRED
        bootstrap.serve_agent(WORKER, port, head_ip, ctx)

    agent = http.server.ThreadingHTTPServer((HEAD, 0), Agent)
    agent.daemon_threads, agent.tokens, agent.more = True, [], threading.Event()
    port = agent.server_address[1]
    threading.Thread(target=agent.serve_forever, daemon=True).start()
    relay = AgentRelay(tmp_path / "routes", ca, *cert("head", HEAD))
    relay.start()

    def request(host=f"{WORKER}:{port}", body=b"hello"):
        """A request as the shim sends it: to the relay, with the worker's address in the Host header."""
        relay_port = int((tmp_path / "routes").read_text().split()[1])
        conn = http.client.HTTPConnection(HEAD, relay_port, timeout=10)
        conn.request("POST", "/x", body=body, headers={"Host": host, "Authorization": "Bearer T"})
        return conn.getresponse()

    yield SimpleNamespace(agent=agent, port=port, relay=relay, request=request, serve_worker=serve_worker, cert=cert, ca=ca, routes_file=tmp_path / "routes",
                          routes=lambda: (tmp_path / "routes").read_text().splitlines()[1:])
    relay.stop()
    agent.shutdown()
    agent.server_close()


def test_a_request_and_a_slow_answer_go_through_the_relay(world):
    world.serve_worker()
    world.relay.add_worker(WORKER, [world.port], [world.port])
    body = b"x" * 1_000_000  # many TLS records, and more than the first read of the relay
    answer = world.request(body=body)
    assert answer.read(len(body)) == body  # the first part arrives before the agent ends its answer, as in a followed log
    world.agent.more.set()
    assert answer.read() == b"more"
    assert world.agent.tokens == ["Bearer T"]


def test_the_relay_sends_nothing_to_an_unknown_address_or_to_a_worker_without_its_cert(world):
    with socket.create_server((WORKER, 0)) as other:
        with pytest.raises((http.client.HTTPException, OSError)):
            world.request(host=f"{WORKER}:{other.getsockname()[1]}")  # not an agent of a worker
        other.settimeout(0)
        with pytest.raises(BlockingIOError):
            other.accept()
    world.serve_worker(cert_ip="127.0.0.3")  # a valid node cert of another worker
    world.relay.add_worker(WORKER, [world.port], [world.port])
    with pytest.raises((http.client.HTTPException, OSError)):
        world.request()
    assert world.agent.tokens == []


def test_the_worker_accepts_only_the_cert_of_the_head(world):
    head_ip = "127.0.0.5"  # every node cert is also for 127.0.0.1, so the head needs another address here
    world.serve_worker(head_ip=head_ip)
    world.agent.more.set()

    def status(*cert, source=head_ip):
        ctx = ssl.create_default_context(cadata=world.ca.decode())
        if cert:
            ctx.load_cert_chain(*cert)
        conn = http.client.HTTPSConnection(WORKER, world.port, timeout=10, context=ctx, source_address=(source, 0))
        conn.request("POST", "/x", body=b"")
        return conn.getresponse().status

    for cert in ((), world.cert("other", "127.0.0.4", instance_id=2)):
        with pytest.raises((http.client.HTTPException, OSError)):
            status(*cert)
    head_cert = world.cert("head2", head_ip)
    with pytest.raises((http.client.HTTPException, OSError)):
        status(*head_cert, source="127.0.0.6")
    assert world.agent.tokens == [] and status(*head_cert) == 200


def test_a_new_worker_on_the_same_ip_takes_over_the_ports_of_an_ended_one(world):
    world.relay.add_worker("192.0.2.1", [40000, 40004, 40005], [40004, 40005])
    world.relay.add_worker("192.0.2.1", [40004, 40008, 40009], [40008, 40009])  # 40004 is now a gRPC port
    assert world.routes() == ["192.0.2.1 40005", "192.0.2.1 40008", "192.0.2.1 40009"]


def test_the_worker_has_a_limit_of_connections_and_a_closed_one_makes_room(world, monkeypatch):
    monkeypatch.setattr(bootstrap, "AGENT_CONNECTIONS", 2)
    world.serve_worker()
    world.relay.add_worker(WORKER, [world.port], [world.port])
    world.agent.more.set()
    held = [socket.create_connection((WORKER, world.port), source_address=(HEAD, 0)) for _ in range(2)]
    with pytest.raises((http.client.HTTPException, OSError)):
        world.request()
    held[0].close()
    time.sleep(0.5)
    assert world.request().status == 200
    held[1].close()


def test_both_ends_go_on_after_a_moment_without_threads_or_file_descriptors(world, monkeypatch):
    world.serve_worker()
    world.relay.add_worker(WORKER, [world.port], [world.port])
    world.agent.more.set()
    fail, start = {"_relay", "relay"}, threading.Thread.start

    def start_or_fail(self):
        name = getattr(getattr(self, "_target", None), "__name__", "")
        if name in fail:
            fail.remove(name)
            raise RuntimeError("can't start new thread")
        start(self)
    monkeypatch.setattr(threading.Thread, "start", start_or_fail)
    for _ in range(2):  # first the relay on the head, then the worker
        with pytest.raises((http.client.HTTPException, OSError)):
            world.request()
    assert not fail and world.request().status == 200

    relay_port = int(world.routes_file.read_text().split()[1])
    clients = [(socket.socket(), address) for address in [(HEAD, relay_port), (WORKER, world.port)] * 2]
    limits = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (0, limits[1]))
    try:
        for client, address in clients:  # two for each: the accept() that waits already has its file descriptor
            client.connect(address)
        time.sleep(0.3)
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, limits)
    for client, _ in clients:
        client.close()
    assert world.request().status == 200

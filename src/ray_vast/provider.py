"""VastNodeProvider: the Ray autoscaler node provider for vast.ai workers.

Ray loads it from `provider: {type: external, module: ray_vast.provider.VastNodeProvider}` and calls
`VastNodeProvider(provider_config, cluster_name)` once per monitor process.

`provider_config` keys (`ray-vast up` writes them):
- `head_ip`: the head public IP (required).
- `secrets_dir`: directory with `ca.pem`, `ca.key`, `head.pem`, `head.key`, `token` and `vast_api_key` (required).
- `security_group_ids` (the cluster's 5 groups, in order), `region` (of the head), `image`, `max_dollars_per_hour`: required.
- `candidate_factor`: default from `config.PROVIDER_DEFAULTS`.
- `image_login_env` (optional): the user's name for the login variable. When it is set, `secrets_dir` also has the file
  `image_login` with the login itself (`vast_api.parse_image_login`), which each rental sends to vast.
- `image_size_gb` (optional; `up` measures it): the pull limit is `2 x image_size / inet_down`, clamped to 5-15 min.
  Without it, 15 min.
- `vast_api_url`, `port_a`, `port_b` (optional, tests only): the vast API base URL (the local end-to-end tests point it at
  a fake vast) and the head server ports (default `config.PORT_A`, `config.PORT_B`). A unit test starts the real head
  server on free ports: a local end-to-end head or a parallel test run on the same host network can hold 7443 and 7444.
`region` and `image_size_gb` are not fields of the user's YAML: `up` adds them to the copy on the head.
Per node type, Ray passes `node_config` (`offer_query`, `disk_gb`) and `resources` to the create call.

Slots are the nodes that Ray sees. A create call makes `count` slots and rents up to `candidate_factor x count`
candidates (vast instances); the first candidates that enroll fill the slots, the rest are destroyed. The read methods
answer from memory. A reconcile thread (every 10 s) lists the vast instances once and applies the rules in
`reconcile_once`. All vast and AWS calls run outside `state.lock`.
Every path that ends a candidate or worker, in the provider and in the head server, goes through `_end`.

Unknown node IDs: `node_tags` returns `{}` (v2 then skips the node as unmanaged), `is_running` returns False.
"""
import logging
import os
import secrets
import threading
import time
import uuid
from pathlib import Path

import boto3
import botocore.exceptions
from ray.autoscaler.node_launch_exception import NodeLaunchException
from ray.autoscaler.node_provider import NodeProvider
from ray.autoscaler.tags import (
    NODE_KIND_HEAD,
    STATUS_UP_TO_DATE,
    TAG_RAY_NODE_KIND,
    TAG_RAY_NODE_STATUS,
    TAG_RAY_USER_NODE_TYPE,
)

from . import pki
from . import state as cluster_state
from .aws_sg import SecurityGroupRules, SgQuotaError, ec2_client_config
from .config import PORT_A, PORT_B, PROVIDER_DEFAULTS, build_offer_query
from .head_server import HeadServer
from .state import BREAKER_FAILED_SLOTS, EARLY_END_S, Candidate, ClusterState, Slot
from .vast_api import IDENTITY_PORTS, VastClient, VastError, label, parse_image_login, redact, sweep

log = logging.getLogger(__name__)

HEAD_ID = "head"
RECONCILE_INTERVAL_S = 10
ENROLL_TIMEOUT_S = 60
HEARTBEAT_TIMEOUT_S = 300  # the worker has the same limit (bootstrap.py); a test checks it
PULL_LIMIT_MIN_S, PULL_LIMIT_MAX_S = 300.0, 900.0
MISSING_GRACE_S = 60  # vast may list a new instance late; a missing instance counts only after this
# vast `actual_status` values that mean the instance is dead or unusable. The only value seen
# in real data is "exited". Other values seen in the wild: "running", "loading", "created" (all pending).
FAILED_STATUSES = {"exited", "error", "failed", "offline"}
PENDING_STATUSES = {None, "", "created", "loading", "rebooting", "running", "scheduling"}


class VastNodeProvider(NodeProvider):
    def __init__(self, provider_config, cluster_name, vast=None, ec2=None, clock=time.time, start_threads=True):
        """`vast`, `ec2`, `clock` and `start_threads` are for tests: a fake vast client, an ec2 client, a clock, and
        False to skip the head server and the reconcile thread (tests then call `reconcile_once` themselves)."""
        super().__init__(provider_config, cluster_name)
        cfg = {**PROVIDER_DEFAULTS, "port_a": PORT_A, "port_b": PORT_B, **provider_config}
        self._cfg, self._clock = cfg, clock
        self._label = label(cluster_name)
        self._head_ip = cfg["head_ip"]
        self._max_dph = cfg["max_dollars_per_hour"]
        self.state = ClusterState()
        self._creating = set()  # slot IDs of create calls in flight: reconcile leaves them and their instances alone
        self._reserved_dph = 0.0  # dollars per hour of rentals in flight (budget check)
        self._request_of_slot = {}  # slot id -> the id of the create call that made it
        # One SG change at a time. Lock order: `_sg_lock`, then `state.lock` (a short read only); never the reverse.
        self._sg_lock = threading.Lock()
        self._failed_revokes = set()  # IPs whose rule removal failed; each reconcile pass tries again (under _sg_lock)
        self._stop = threading.Event()
        self._seen_statuses = set()  # unknown vast statuses are logged once each

        secrets_dir = Path(cfg["secrets_dir"])
        read = lambda name: (secrets_dir / name).read_bytes()
        ca_cert, ca_key = read("ca.pem"), read("ca.key")
        self._ca_fingerprint = pki.ca_fingerprint(ca_cert)
        expiry = pki.expiry_warning(ca_cert)
        if expiry:
            log.warning(expiry)
        self._image_login, self._login_secrets = None, []
        if cfg.get("image_login_env"):
            self._image_login = read("image_login").decode().strip()
            _, registry_token, _ = parse_image_login(self._image_login)  # a bad login fails here, not at the first rental
            self._login_secrets = [registry_token]
        self._vast = vast or VastClient(read("vast_api_key").decode().strip(), **(
            {"base_url": cfg["vast_api_url"]} if cfg.get("vast_api_url") else {}))
        self._sg = SecurityGroupRules(
            ec2 or boto3.client("ec2", region_name=cfg["region"], config=ec2_client_config()),
            cfg["security_group_ids"], cluster_name)
        package = Path(__file__).parent
        self._bootloader = (package / "worker" / "bootloader.sh").read_text()

        # Start-up sweep: a new provider means a new GCS, so every old instance and rule is useless.
        sweep(self._vast, self._vast.list_instances(), cluster_name)  # a failed destroy: the orphan sweep tries again
        self._sg.revoke_all()

        self.head_server = HeadServer(
            self.state, self._end, ca_cert, ca_key, secrets_dir / "head.pem", secrets_dir / "head.key",
            read("token").decode().strip(),
            (package / "shim" / "librayvast_shim.so").read_bytes(), (package / "worker" / "bootstrap.py").read_bytes(),
            self._head_ip, cfg["port_a"], cfg["port_b"], cluster_name, metrics=cfg["metrics"],
            routes_path=os.environ["RAYVAST_AGENT_ROUTES"], clock=clock)
        if start_threads:
            self.head_server.start()
            self._thread = threading.Thread(target=self._reconcile_loop, name="ray-vast-reconcile", daemon=True)
            self._thread.start()

    def close(self):
        """Stop the reconcile thread and the head server. Instances stay; the next provider sweeps them."""
        self._stop.set()
        self.head_server.stop()

    # ---- read methods: memory only, no network ----

    def non_terminated_nodes(self, tag_filters):
        with self.state.lock:
            nodes = {HEAD_ID: self._head_tags()}
            nodes.update({slot.id: self._slot_tags(slot) for slot in self.state.slots.values()})
        return [i for i, tags in nodes.items() if all(tags.get(k) == v for k, v in tag_filters.items())]

    def is_running(self, node_id):
        with self.state.lock:
            slot = self.state.slots.get(node_id)
            return node_id == HEAD_ID or (slot is not None and slot.instance_id in self.state.candidates)

    def is_terminated(self, node_id):
        with self.state.lock:
            return node_id != HEAD_ID and node_id not in self.state.slots

    def node_tags(self, node_id):
        with self.state.lock:
            if node_id == HEAD_ID:
                return self._head_tags()
            slot = self.state.slots.get(node_id)
            return self._slot_tags(slot) if slot else {}

    def set_node_tags(self, node_id, tags):
        with self.state.lock:
            slot = self.state.slots.get(node_id)
            if slot is not None:
                slot.tags.update(tags)

    def internal_ip(self, node_id):
        return self.external_ip(node_id)

    def external_ip(self, node_id):
        with self.state.lock:
            slot = self.state.slots.get(node_id)
            cand = self.state.candidates.get(slot.instance_id) if slot else None
        return self._head_ip if node_id == HEAD_ID else (cand.public_ip if cand else None)

    def _head_tags(self):
        return {TAG_RAY_NODE_KIND: NODE_KIND_HEAD, TAG_RAY_USER_NODE_TYPE: "head", TAG_RAY_NODE_STATUS: STATUS_UP_TO_DATE}

    def _slot_tags(self, slot):
        return {**slot.tags, TAG_RAY_NODE_STATUS: slot.status}

    # ---- create and terminate ----

    def create_node_with_resources_and_labels(self, node_config, tags, count, resources, labels):
        node_type = tags[TAG_RAY_USER_NODE_TYPE]
        pause_left = self.state.launch_pause_left(node_type, self._clock())
        if pause_left:
            raise NodeLaunchException("repeated enrollment failures", f"node type {node_type!r}: {BREAKER_FAILED_SLOTS} slots "
                                      f"in a row ended with no enrolled worker; no launches for {pause_left:.0f} s more",
                                      None)
        query = build_offer_query({"resources": {"GPU": 0, **resources}, "node_config": node_config}, node_type)
        query["allocated_storage"] = node_config["disk_gb"]  # vast then puts the price of this disk into `dph_total`
        request_id = uuid.uuid4().hex
        with self.state.lock:
            slots = [Slot(self.state.new_slot_id(), node_type, dict(tags)) for _ in range(count)]
            for slot in slots:
                self.state.add_slot(slot)
                self._request_of_slot[slot.id] = request_id
                self._creating.add(slot.id)

        env = {
            "RAYVAST_HEAD_IP": self._head_ip,
            "RAYVAST_PORT_A": str(self._cfg["port_a"]),
            "RAYVAST_PORT_B": str(self._cfg["port_b"]),
            "RAYVAST_BOOTSTRAP_SHA256": self.head_server.bootstrap_sha256,
            "RAYVAST_CA_SHA256": self._ca_fingerprint,
            "RAYVAST_CLUSTER": self.cluster_name,
        }
        rented, over_budget = 0, False
        # One candidate on each offer IP in one call: on an IP without hairpin NAT the head refuses all but one, and each
        # refused slot counts for the rent-loop breaker. An offer without an IP is not limited.
        rented_ips = set()
        skipped_ips = set()  # the IPs skipped for no hairpin NAT, logged once for each call
        try:
            offers = self._vast.search_offers(query)
            for offer in offers:
                if rented >= self._cfg["candidate_factor"] * count:
                    break
                dph = offer["dph_total"]
                with self.state.lock:
                    if self.state.is_blocked(offer["machine_id"], self._clock()):
                        continue
                    # The head refuses a second worker on an IP without hairpin NAT (head_server.enroll).
                    ip = offer.get("public_ipaddr")
                    if ip in rented_ips:
                        continue
                    if self.state.no_hairpin_ip_has_worker(ip):
                        skipped_ips.add(ip)
                        continue
                    if self.state.total_dph() + self._reserved_dph + dph > self._max_dph:
                        over_budget = True
                        continue
                    self._reserved_dph += dph
                size_gb, inet_down = self._cfg.get("image_size_gb"), offer.get("inet_down")
                pull_limit = PULL_LIMIT_MAX_S
                if size_gb and inet_down:  # inet_down is in Mb/s, the image in GB
                    pull_limit = min(max(2 * size_gb * 8000 / inet_down, PULL_LIMIT_MIN_S), PULL_LIMIT_MAX_S)
                instance_id = None
                join_token = secrets.token_hex(32)  # one per candidate; the head shows it once in /enroll
                try:
                    instance_id = self._vast.create_instance(
                        offer["id"], self._cfg["image"], {**env, "RAYVAST_JOIN_TOKEN": join_token},
                        ["sh", "-c", self._bootloader], self._label, node_config["disk_gb"],
                        identity_ports=min(len(IDENTITY_PORTS), offer["direct_port_count"]), image_login=self._image_login)
                except VastError as e:
                    log.warning("renting offer %s failed: %s", offer["id"], e)
                finally:
                    with self.state.lock:  # the reservation ends in the same section that records the rental
                        self._reserved_dph -= dph
                        if instance_id is not None:
                            self.state.add_candidate(Candidate(
                                instance_id, slots[rented % count].id, offer["id"], offer["machine_id"], node_type,
                                rented_at=self._clock(), dph_total=dph,
                                gpus=int(resources.get("GPU", 0)), cpus=int(resources["CPU"]), pull_limit_s=pull_limit,
                                join_token=join_token))
                if instance_id is None:
                    continue
                rented += 1
                if ip:
                    rented_ips.add(ip)
        finally:
            with self.state.lock:
                self._creating.difference_update(s.id for s in slots)
                if rented == 0:
                    for slot in slots:
                        self.state.remove_slot(slot.id)
        for ip in sorted(skipped_ips):
            log.info("create %d x %s: skipped the offers on public IP %s: no hairpin NAT there, and a worker is already on it",
                     count, node_type, ip)
        if rented == 0:
            category, why = ("budget", f"every matching offer would pass max_dollars_per_hour {self._max_dph}") if over_budget \
                else ("no offers", "no rentable offer matches the node type query")
            raise NodeLaunchException(category, f"node type {node_type!r}: {why}", None)
        log.info("create %d x %s: rented %d candidates", count, node_type, rented)
        return {slot.id: slot.id for slot in slots}

    def terminate_node(self, node_id):
        if node_id == HEAD_ID:
            log.warning("ignoring terminate for the head node")
            return
        with self.state.lock:
            slot = self.state.remove_slot(node_id)
            if slot is None:
                return
            ending = [c for c in self.state.candidates.values() if c.instance_id == slot.instance_id
                      or (c.slot_id == slot.id and c.instance_id not in self.state.enrolled)]
        for cand in ending:
            self._end(cand, "terminated by the autoscaler")

    # ---- ending instances ----

    def _end(self, cand, reason, block_kind=None, unless_enrolled=False):
        """End a candidate or worker: block its host when `block_kind` is given, drop it and the slot that it fills
        from state, lower the IP ref count, destroy the instance, and remove the SG rule at 0. The one ending path for
        the provider and the head server. The block happens on every call (a check can fail after another
        path ended the candidate); the rest only for the first caller for an instance. The kind "early end" is for a worker
        that ends by itself: it blocks the host only at the second worker that ends within EARLY_END_S after its enrollment.
        One can be bad luck, and the cause can be the user's image: then the good hosts must not run out. It never
        raises for a failed destroy or a failed rule removal: its callers are the reconcile pass and the head server's
        request threads.
        A free slot stays; the reconcile pass removes it and counts it for the rent-loop breaker. `unless_enrolled`: the
        caller decided on a candidate that was not enrolled; one that the head server enrolled since then stays."""
        instance_id = cand.instance_id
        with self.state.lock:
            if unless_enrolled and instance_id in self.state.enrolled:
                return
            if block_kind and block_kind != "early end":
                self.state.block(cand.machine_id, reason, block_kind, self._clock())
            if self.state.remove_candidate(instance_id) is None:
                return
            for slot in [s for s in self.state.slots.values() if s.instance_id == instance_id]:
                self.state.remove_slot(slot.id)
            remaining = self.state.ip_ref_remove(cand.public_ip) if cand.public_ip else None
            now, skip_host = self._clock(), False
            if block_kind == "early end" and cand.enrolled_at is not None and now - cand.enrolled_at <= EARLY_END_S:
                skip_host = cand.machine_id in self.state.early_end_hosts
                self.state.early_end_hosts.add(cand.machine_id)
                if skip_host:
                    self.state.block(cand.machine_id, reason, block_kind, now)
        log.warning("ending instance %s (machine %s, ip %s): %r", instance_id, cand.machine_id, cand.public_ip,
                    reason[:300])
        if skip_host:
            log.warning("machine %s is skipped for 1 hour: at least 2 of its workers ended within %d min after enrollment",
                        cand.machine_id, EARLY_END_S // 60)
        try:
            self._vast.destroy_instance(instance_id)
        except Exception as e:  # noqa: BLE001 - the orphan sweep retries
            # A VastError text is redacted. Any other text may hold a secret, so log only its type.
            log.error("destroy of instance %s failed (the orphan sweep retries): %s", instance_id,
                      e if isinstance(e, VastError) else type(e).__name__)
        if remaining == 0:
            self._revoke_unused(cand.public_ip)

    def _revoke_unused(self, ip):
        """Remove the SG rule if no candidate or worker uses the IP any more (checked again under the SG lock). A failed
        removal never raises; the IP stays in `_failed_revokes` and the next reconcile pass tries again."""
        with self._sg_lock:
            self._failed_revokes.discard(ip)
            with self.state.lock:
                in_use = self.state.ip_refs.get(ip, 0) > 0
            if in_use:
                return
            try:
                self._sg.revoke_ip(ip)
            except (botocore.exceptions.ClientError, botocore.exceptions.BotoCoreError) as e:  # never raise (see _end)
                code = e.response["Error"]["Code"] if isinstance(e, botocore.exceptions.ClientError) else None
                log.error("revoke of the SG rule for %s failed (the next reconcile pass retries): %s %s", ip,
                          type(e).__name__, code or "")
                self._failed_revokes.add(ip)

    # ---- reconcile ----

    def _reconcile_loop(self):
        while not self._stop.wait(RECONCILE_INTERVAL_S):
            try:
                self.reconcile_once()
            except Exception:
                log.exception("reconcile pass failed")

    def reconcile_once(self):
        now = self._clock()
        try:
            instances = self._vast.list_instances()
        except VastError as e:
            log.warning("reconcile: list of instances failed, skipping this pass: %s", e)
            return
        by_id = {i["id"]: i for i in instances if i.get("label") == self._label}
        ended_ids = set()

        # 1. Judge each candidate and worker against what vast says. Each end is the keyword arguments of its `_end`.
        to_end, newly_running = [], []
        with self.state.lock:
            for cand in list(self.state.candidates.values()):
                instance = by_id.get(cand.instance_id)
                enrolled = cand.instance_id in self.state.enrolled
                status = instance.get("actual_status") if instance else None
                vast_ip = instance.get("public_ipaddr") if instance else None
                if instance is not None:
                    cand.last_seen_at = now
                end = None
                if instance is None:
                    # One listing can miss an instance (a partial answer, a label edited in the console). So the grace
                    # counts from the last listing that had it, not from the rental.
                    if now - (cand.last_seen_at or cand.rented_at) > MISSING_GRACE_S:
                        end = {"reason": "instance is gone from vast", "block_kind": "early end"}
                elif status in FAILED_STATUSES or str(instance.get("status_msg") or "").lower().startswith("error"):
                    status_msg = redact(str(instance.get("status_msg")), self._login_secrets)  # a failed pull can show the login
                    end = {"reason": f"instance status {status!r}: {status_msg[:100]}",
                           "block_kind": "early end" if enrolled else "network"}
                elif cand.public_ip and vast_ip and vast_ip != cand.public_ip:
                    end = {"reason": "public IP changed", "block_kind": "early end"}
                elif enrolled:
                    if now - (cand.last_heartbeat or cand.running_at or cand.rented_at) > HEARTBEAT_TIMEOUT_S:
                        end = {"reason": "no heartbeat for 5 min", "block_kind": "early end"}
                elif status == "running" and vast_ip and cand.running_at is None:
                    # first time running: record the IP (never refreshed) and its ref count
                    cand.public_ip, cand.running_at = vast_ip, now
                    self.state.ip_ref_add(vast_ip)
                    newly_running.append(cand)
                elif cand.running_at is not None:
                    if now - cand.running_at > ENROLL_TIMEOUT_S:
                        end = {"reason": f"not enrolled {ENROLL_TIMEOUT_S} s after running", "block_kind": "timeout",
                               "unless_enrolled": True}
                elif now - cand.rented_at > cand.pull_limit_s:
                    end = {"reason": f"not running with an IP after {cand.pull_limit_s:.0f} s", "block_kind": "timeout",
                           "unless_enrolled": True}
                if status not in PENDING_STATUSES | FAILED_STATUSES and status not in self._seen_statuses:
                    self._seen_statuses.add(status)
                    log.warning("reconcile: unknown vast actual_status %r (treated as pending)", status)
                if end:
                    to_end.append((cand, end))

        # 2. A rule for each new candidate IP. Without the rule, the candidate cannot reach the head, so it ends at once.
        # Its host is not blocked: the fault is on the AWS side. boto has already tried again.
        for cand in newly_running:
            try:
                with self._sg_lock:
                    # The candidate can end between step 1 and here (terminate_node, the head server). Then its
                    # `_end` has already removed the rule; a rule added now would stay until `down`.
                    with self.state.lock:
                        in_use = self.state.ip_refs.get(cand.public_ip, 0) > 0
                    if in_use:
                        self._sg.allow_ip(cand.public_ip)
            except SgQuotaError as e:
                to_end.append((cand, {"reason": str(e)}))
            except (botocore.exceptions.ClientError, botocore.exceptions.BotoCoreError) as e:
                to_end.append((cand, {"reason": f"the security group rule failed: {e}"}))
        for cand, end in to_end:
            self._end(cand, **end)
            ended_ids.add(cand.instance_id)

        # 3. Candidates of a finished request; instances that are not ours to keep (orphan sweep).
        request_ends, keep = [], None
        with self.state.lock:
            open_requests = {self._request_of_slot.get(s.id) for s in self.state.slots.values() if s.instance_id is None}
            for cand in self.state.candidates.values():
                if cand.instance_id not in self.state.enrolled and self._request_of_slot.get(cand.slot_id) not in open_requests:
                    request_ends.append(cand)
            if not self._creating:  # a create call may hold an instance that is not recorded yet
                keep = set(self.state.candidates) | ended_ids
        for cand in request_ends:
            self._end(cand, "its request has no free slot left", unless_enrolled=True)
        if keep is not None:
            sweep(self._vast, instances, self.cluster_name, keep)
        with self._sg_lock:
            failed_revokes = list(self._failed_revokes)
        for ip in failed_revokes:
            self._revoke_unused(ip)

        # 4. Slots: drop a slot whose worker is gone. Drop a free slot only when no pending candidate of its node type is
        # left (the head server fills any free slot of the type). Forget request entries that nothing points at.
        with self.state.lock:
            for slot in list(self.state.slots.values()):
                if slot.id in self._creating:
                    continue
                worker = self.state.candidates.get(slot.instance_id)
                if slot.instance_id is not None and worker is None:
                    self.state.remove_slot(slot.id)
                elif worker is not None:
                    if worker.last_heartbeat and slot.status == "setting-up":
                        slot.status = STATUS_UP_TO_DATE
                elif not any(c.node_type == slot.node_type and c.instance_id not in self.state.enrolled
                             for c in self.state.candidates.values()):
                    self.state.remove_slot(slot.id)
                    if self.state.slot_failed(slot.node_type, now):  # rent-loop breaker
                        log.error("node type %r: %d slots in a row ended with no enrolled worker; no new launches of "
                                  "this type for %d s", slot.node_type, BREAKER_FAILED_SLOTS, cluster_state.BREAKER_PAUSE_S)
            in_use = set(self.state.slots) | {c.slot_id for c in self.state.candidates.values()}
            for slot_id in [i for i in self._request_of_slot if i not in in_use and i not in self._creating]:
                del self._request_of_slot[slot_id]

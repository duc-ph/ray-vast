"""Thin client for the vast.ai REST API (the calls that ray-vast needs)."""
import logging
import random
import re
import time

import requests

log = logging.getLogger(__name__)

BASE_URL = "https://console.vast.ai/api/v0"
IDENTITY_PORTS = range(70000, 70064)  # at most; a rental asks for the first min(64, offer direct_port_count)
TIMEOUT_S = 30
TRIES = 5
BACKOFF_BASE_S = 1.0
BACKOFF_MAX_S = 8.0
_SECRET_RES = (
    re.compile(r'("[^"]*(?:api_key|token)[^"]*"\s*:\s*)"[^"]*"', re.IGNORECASE),
    re.compile(r"Bearer\s+\S+", re.IGNORECASE),
)


def label(cluster):
    """The vast label of the cluster's instances. It is also the description of the cluster's security group rules:
    one marker finds everything of the cluster."""
    return f"ray-vast:{cluster}"


def redact(text, secrets):
    """Return `text`, or one fixed message if it holds a secret or the first 8 characters of one (a cut-off secret).
    The compare ignores the escapes of JSON and of a Python repr. Cut the text after this call, never before it."""
    def plain(s):
        return re.sub(r"\\+u([0-9a-fA-F]{4})", lambda m: chr(int(m[1], 16)), s).replace("\\", "")

    if any(start in plain(text) for start in (plain(s)[:8] for s in secrets) if start):
        return "<hidden: the answer of vast holds a secret>"
    return text


def parse_image_login(login):
    """Return (user, token, registry) of a login string `-u <user> -p <token> <registry>`, as for `docker login`.
    The registry comes last; without one it is Docker Hub. The error does not show the string."""
    words, values = login.split(), {}
    while len(words) > 1 and words[0] in ("-u", "--username", "-p", "--password"):
        values[words[0].lstrip("-")[0]] = words[1]
        words = words[2:]
    if len(values) != 2 or len(words) > 1 or (words and words[0].startswith("-")):
        raise ValueError("the image login must have the form `-u <user> -p <token> <registry>` (its value is not shown)")
    return values["u"], values["p"], words[0] if words else "docker.io"


def sweep(vast, instances, cluster, keep=()):
    """Destroy each instance in `instances` (a vast list) that has the cluster's label and whose ID is not in `keep`.
    Return their IDs. The one sweep of the start-up sweep, the orphan sweep and `down`. The caller passes the list,
    so the orphan sweep can judge its `keep` set against the same list. A failed destroy does not stop the sweep: the
    caller's next sweep tries again. The log holds a VastError text (redacted) or only the type of another error."""
    found = [i["id"] for i in instances if i.get("label") == label(cluster) and i["id"] not in keep]
    for instance_id in found:
        log.warning("sweep: destroying instance %s with label %s", instance_id, label(cluster))
        try:
            vast.destroy_instance(instance_id)
        except Exception as e:  # noqa: BLE001 - one failed destroy must not stop the sweep
            log.error("sweep: destroy of instance %s failed (the next sweep tries again): %s", instance_id,
                      e if isinstance(e, VastError) else type(e).__name__)
    return found


class VastError(Exception):
    """A vast API call failed. Holds no auth header and no instance key."""

    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class VastClient:
    def __init__(self, api_key, base_url=BASE_URL, sleep=time.sleep, jitter=random.random):
        self.base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._sleep = sleep
        self._jitter = jitter
        self._session = requests.Session()

    def _request(self, method, path, json=None, retry_unsafe=True, secrets=()):
        """Return the response, or None for HTTP 404. Retries 429, 5xx and connection errors with backoff.

        `secrets`: an error body that holds one of these values is hidden (`redact`).
        """
        headers = {"Authorization": f"Bearer {self._api_key}"}
        for attempt in range(1, TRIES + 1):
            error = None
            try:
                resp = self._session.request(method, self.base_url + path, headers=headers, json=json, timeout=TIMEOUT_S)
                status = resp.status_code
            except requests.RequestException as e:
                status, error = None, type(e).__name__  # the exception text may hold the URL or headers
            if error and (not retry_unsafe or attempt == TRIES):
                raise VastError(f"{method} {path}: {error}")
            if status is not None:
                if status == 404:
                    return None
                if status < 400:
                    return resp
                if not (status == 429 or (status >= 500 and retry_unsafe)) or attempt == TRIES:
                    body = redact(resp.text, secrets)  # first: the patterns can cut a secret in half
                    for pattern in _SECRET_RES:
                        body = pattern.sub(lambda m: (m.group(1) + '"<redacted>"') if m.lastindex else "Bearer <redacted>", body)
                    body = body[:300]
                    raise VastError(f"{method} {path}: HTTP {status}: {body}", status=status)
            delay = min(BACKOFF_BASE_S * 2 ** (attempt - 1), BACKOFF_MAX_S) * (1 + self._jitter())
            log.warning("%s %s: HTTP %s, retry %d/%d in %.1f s", method, path, status or "connection error",
                        attempt, TRIES - 1, delay)
            self._sleep(delay)

    def search_offers(self, query, limit=100):
        """Return the offers matching `query` (vast filter dict), cheapest first."""
        body = {**query, "order": [["dph_total", "asc"]], "type": "on-demand", "limit": limit}
        resp = self._request("POST", "/bundles/", json=body)
        if resp is None:
            raise VastError("POST /bundles/: HTTP 404", status=404)
        return resp.json()["offers"]

    def create_instance(self, offer_id, image, env, args, label, disk_gb, identity_ports, image_login=None):
        """Rent `offer_id` with the first `identity_ports` identity ports and return the new instance ID. The
        per-instance key in the response is dropped. `image_login`: the registry login for a private image, in a form
        that `parse_image_login` accepts; vast gets it in the one form of its docs."""
        body = {
            "client_id": "me",
            "image": image,
            "env": {**{f"-p {p}:{p}": "1" for p in IDENTITY_PORTS[:identity_ports]}, **env},
            "runtype": "args",
            "args": args,
            "label": label,
            "disk": disk_gb,
        }
        # vast may echo the env in an error, in any form: `redact` hides an error that holds one of these values (the join token).
        secrets = [v for k, v in env.items() if v and re.search("token|key", k, re.IGNORECASE)]
        if image_login:
            user, registry_token, registry = parse_image_login(image_login)
            body["image_login"] = f"-u {user} -p {registry_token} {registry}"
            secrets.append(registry_token)
        # A 5xx or a lost connection may still have rented the offer, so only 429 retries (no duplicate rentals).
        resp = self._request("PUT", f"/asks/{offer_id}/", json=body, retry_unsafe=False, secrets=secrets)
        if resp is None:
            raise VastError(f"PUT /asks/{offer_id}/: offer not found", status=404)
        result = resp.json()
        result.pop("instance_api_key", None)
        if not result.get("success", True) or "new_contract" not in result:
            reason = {k: result.get(k) for k in ("success", "error", "msg") if k in result}
            raise VastError(f"PUT /asks/{offer_id}/: {redact(str(reason), secrets)[:300]}")
        log.info("rented offer %s as instance %s", offer_id, result["new_contract"])
        return int(result["new_contract"])

    def list_instances(self):
        """Return all instances of the account."""
        resp = self._request("GET", "/instances/")
        if resp is None:
            raise VastError("GET /instances/: HTTP 404", status=404)
        return resp.json()["instances"]

    def destroy_instance(self, instance_id):
        """Destroy the instance. An instance that is already gone counts as success."""
        resp = self._request("DELETE", f"/instances/{instance_id}/")
        if resp is not None and resp.json().get("success") is False:
            raise VastError(f"DELETE /instances/{instance_id}/: success false")

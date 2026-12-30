import copy
import pathlib

import pytest
import requests
import yaml

from ray_vast.config import bootstrap_config, build_offer_query

EXAMPLES = sorted(pathlib.Path(__file__).parents[1].joinpath("src/ray_vast/examples").glob("*.yaml"))

BASE = {
    "cluster_name": "t",
    "provider": {"image": "img", "max_dollars_per_hour": 2},
    "head_node_type": "head",
    "available_node_types": {
        "head": {"resources": {"CPU": 0}, "node_config": {"region": "us-west-2"}},
        "w": {
            "resources": {"CPU": 4, "GPU": 2},
            "node_config": {"offer_query": {"gpu_ram": {"gte": 24000}}},
        },
    },
}
HEAD, WORKER = "available_node_types.head", "available_node_types.w"
DELETE = object()


def make(edits=None):
    """BASE with dotted-path edits, for example make({"provider.image": DELETE})."""
    config = copy.deepcopy(BASE)
    for path, value in (edits or {}).items():
        *parents, key = path.split(".")
        target = config
        for parent in parents:
            target = target[parent]
        if value is DELETE:
            del target[key]
        else:
            target[key] = value
    return config


def query(offer_query, cpu=4, gpu=2):
    return build_offer_query({"resources": {"CPU": cpu, "GPU": gpu}, "node_config": {"offer_query": offer_query}}, "w")


@pytest.mark.parametrize("cpu, cores, ports", [
    (0, 5, 10),  # a host with 4 effective cores runs only 2 processes at once; a host with 5 runs 6
    (4, 5, 14),  # ports: 6 fixed identity ports, 4 for the library helpers, and one for each CPU
    (8, 8, 18),
    (96, 96, 64),  # no worker runs more than 54 processes at once, so a bigger CPU asks for no more than 64 ports
])
def test_offer_query_adds_the_filters_that_let_a_worker_run_one_process_for_each_cpu(cpu, cores, ports):
    assert query({}, cpu=cpu) == {"num_gpus": {"eq": 2}, "cpu_cores_effective": {"gte": cores}, "direct_port_count": {"gte": ports},
                                  "rentable": {"eq": True}}


@pytest.mark.parametrize("user", [
    {"verified": {"eq": False}, "datacenter": {"eq": False}},
    {"gpu_ram": {"gte": 1000, "lte": 32000}},  # 1000 MB is the smallest value that is not taken for GB
    {"dlperf": {"gte": 8, "lte": 8}},
    {"geolocation": {"notin": ["CN", "RU"]}},
    {"cpu_cores_effective": {"gte": 8, "lt": 16}},  # stricter than the added filter
    {"cpu_cores_effective": {"gt": 5}},
    {"cpu_cores_effective": {"eq": 5}},
    {"cpu_cores_effective": {"in": [5, 8]}},
    {"direct_port_count": {"gte": 100}},
    {"num_gpus": {"eq": 2}},
])
def test_offer_query_keeps_the_user_filters(user):
    result = query(user)
    assert {field: result[field] for field in user} == user


def test_offer_query_takes_the_gpu_count_as_a_list_of_one():
    assert query({"num_gpus": {"in": [2]}})["num_gpus"] == {"eq": 2}


@pytest.mark.parametrize("field, condition, problem", [
    ("cpu_cores_effective", {"gte": 4}, "looser"),
    ("cpu_cores_effective", {"gt": 4}, "looser"),
    ("cpu_cores_effective", {"lt": 16}, "looser"),
    ("cpu_cores_effective", {"eq": 2}, "looser"),
    ("cpu_cores_effective", {"in": [2, 8]}, "looser"),
    ("direct_port_count", {"gte": 13}, "looser"),
    ("num_gpus", {"eq": 1}, "from the node type"),
    ("num_gpus", {"in": [2, 4]}, "from the node type"),
    ("gpu_ram", {"gte": 24}, "unit is MB"),
    ("cpu_ram", {"gte": 999}, "unit is MB"),
    ("gpu_total_ram", {"in": [24, 48000]}, "unit is MB"),
    ("gpu_ram", {"gte": "24GB"}, "not a number"),
    ("gpu_ram", {"gte": True}, "not a number"),
    ("geolocation", {"in": "US"}, "needs a list"),
    ("geolocation", {"notin": "US"}, "needs a list"),
    ("dlperf", {"gte": [40]}, "scalar"),
    ("dlperf", {"min": 40}, "'min'"),
    ("dlperf", {}, "mapping"),
    ("dlperf", 40, "mapping"),
    ("dlperf", {"gte": 8, "lt": 4}, "never match"),
    ("dlperf", {"gte": 8, "lte": 4}, "never match"),
    ("dlperf", {"gt": 8, "lte": 8}, "never match"),
    ("dlperf", {"gte": 8, "lt": 8}, "never match"),
])
def test_offer_query_rejects_a_filter_that_finds_no_offer_or_a_wrong_one(field, condition, problem):
    with pytest.raises(ValueError, match=rf"'w'.*'{field}'.*{problem}"):
        query({field: condition})


def test_bootstrap_fills_the_defaults_and_does_not_change_its_input():
    config = make()
    result, warnings = bootstrap_config(config)
    assert warnings == [] and config == BASE
    assert result["provider"] == {
        "image": "img", "max_dollars_per_hour": 2, "candidate_factor": 2, "metrics": False,
        "type": "external", "module": "ray_vast.provider.VastNodeProvider", "disable_node_updaters": True}
    assert result["available_node_types"]["head"]["node_config"]["instance_type"] == "t3.large"
    assert result["available_node_types"]["w"]["node_config"]["disk_gb"] == 50


@pytest.mark.parametrize("path, value", [
    ("provider.candidate_factor", 1), ("provider.metrics", True), ("max_workers", 2),
    (f"{HEAD}.node_config.instance_type", "m7i.xlarge"), (f"{WORKER}.node_config.disk_gb", 120),
    (f"{WORKER}.resources.GPU", 0),  # a CPU node
])
def test_bootstrap_keeps_a_value_that_the_user_sets(path, value):
    result = bootstrap_config(make({f"{WORKER}.max_workers": 5, path: value}))[0]
    for key in path.split("."):
        result = result[key]
    assert result == value


@pytest.mark.parametrize("path, value, problem", [
    ("cluster_name", DELETE, "cluster_name"),
    ("provider.image", DELETE, "provider.image"),
    ("provider.max_dollars_per_hour", DELETE, "provider.max_dollars_per_hour"),
    *[("provider.max_dollars_per_hour", budget, "max_dollars_per_hour must be a number above 0") for budget in (0, "5", True)],
    *[("provider.metrics", value, "provider.metrics must be true or false") for value in ("yes", 1, None)],
    ("head_node_type", "nope", "head_node_type 'nope'"),
    (f"{HEAD}.resources", DELETE, "'head'.*resources"),
    (f"{HEAD}.resources", {"CPU": 2}, "'head'.*CPU must be 0"),
    (f"{HEAD}.node_config.region", DELETE, "'head'.*node_config.region is required"),
    (f"{WORKER}.node_config", {}, "'w'.*offer_query"),
    *[(f"{WORKER}.resources.{field}", bad, f"'w'.*{field}") for field in ("CPU", "GPU") for bad in (DELETE, True, -1)],
    (f"{WORKER}.node_config.offer_query", {"num_gpus": {"eq": 1}}, "'w'.*'num_gpus'"),  # the offer query is checked too
])
def test_bootstrap_rejects_a_bad_config_and_names_the_field(path, value, problem):
    with pytest.raises(ValueError, match=problem):
        bootstrap_config(make({path: value}))


@pytest.mark.parametrize("value", [None, "", ["-u", "me", "-p", "hush"], "-u me -p hush ghcr.io", "hush/+=", "HUSH\n"])
def test_bootstrap_rejects_an_image_login_env_that_is_no_variable_name_and_does_not_show_it(value):
    with pytest.raises(ValueError, match="provider.image_login_env must be the name of an environment variable") as e:
        bootstrap_config(make({"provider.image_login_env": value}))
    assert "hush" not in str(e.value).lower()


@pytest.mark.parametrize("cpu, warns", [(54, False), (55, True)])
def test_bootstrap_warns_when_cpu_is_above_the_processes_at_once(cpu, warns):
    warnings = bootstrap_config(make({f"{WORKER}.resources.CPU": cpu}))[1]
    assert ["'w'" in w and "54" in w for w in warnings] == [True] * warns


def test_bootstrap_sets_max_workers_to_the_sum_of_the_worker_types_when_missing():
    worker = {**BASE["available_node_types"]["w"], "max_workers": 3}
    config = make({WORKER: worker, f"{WORKER}2": {**worker, "max_workers": 4},
                   f"{WORKER}3": BASE["available_node_types"]["w"]})  # Ray counts a missing per-type max_workers as 0
    assert bootstrap_config(config)[0]["max_workers"] == 7


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.name)
def test_example_passes_validation_and_ray_validate_config(path):
    from ray.autoscaler._private.util import validate_config

    config, warnings = bootstrap_config(yaml.safe_load(path.read_text()))
    validate_config(config)
    assert warnings == []


@pytest.mark.live
@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.name)
def test_live_example_query_returns_offers(path):
    config, _ = bootstrap_config(yaml.safe_load(path.read_text()))
    for name, node_type in config["available_node_types"].items():
        if name == config["head_node_type"]:
            continue
        body = build_offer_query(node_type, name)
        response = requests.post(
            "https://console.vast.ai/api/v0/bundles/",
            json={**body, "limit": 5, "type": "on-demand"},
            timeout=30,
        )
        response.raise_for_status()
        assert len(response.json()["offers"]) >= 1, name


def test_the_constants_of_the_worker_match_the_copies_on_the_head():
    """The bootstrap uses only the stdlib, so it keeps its own copies of the constants."""
    from ray_vast import config, provider, vast_api
    from ray_vast.worker import bootstrap

    assert bootstrap.IDENTITY_PORT_IDS == vast_api.IDENTITY_PORTS
    assert config.MIN_DIRECT_PORTS == bootstrap.FIXED_PORTS + bootstrap.MIN_WORKER_PORTS
    assert config.WORKER_PORTS == len(vast_api.IDENTITY_PORTS) - bootstrap.FIXED_PORTS
    assert config.MAX_PROCESSES == config.WORKER_PORTS - bootstrap.LIBRARY_PORTS
    assert provider.HEARTBEAT_TIMEOUT_S == bootstrap.HEARTBEAT_TIMEOUT_S

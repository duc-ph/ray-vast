import json
import logging
import os
import pathlib

import pytest
import requests
import responses

from ray_vast.vast_api import BASE_URL, VastClient, VastError, parse_image_login

SECRET = "SECRET123"
CREATE_OK = {"success": True, "new_contract": 12345678, "instance_api_key": SECRET}


@pytest.fixture
def sleeps():
    return []


@pytest.fixture
def client(sleeps):
    return VastClient("ACCOUNTKEY", sleep=sleeps.append, jitter=lambda: 0.5)


def create(client, offer_id=1, env=None, **options):
    return client.create_instance(offer_id, "img:1", env or {}, ["bash", "-c", "x"], "lbl", 20, identity_ports=20, **options)


@responses.activate
def test_search_offers_sends_query_and_returns_offers(client):
    responses.post(f"{BASE_URL}/bundles/", json={"offers": [{"id": 1}, {"id": 2}]})
    assert client.search_offers({"num_gpus": {"eq": 0}}, limit=5) == [{"id": 1}, {"id": 2}]
    [call] = responses.calls
    assert json.loads(call.request.body) == {"num_gpus": {"eq": 0}, "order": [["dph_total", "asc"]], "type": "on-demand", "limit": 5}
    assert call.request.headers["Authorization"] == "Bearer ACCOUNTKEY"


@responses.activate
def test_create_instance_rents_the_offer_with_the_given_number_of_identity_ports(client):
    responses.put(f"{BASE_URL}/asks/1/", json=CREATE_OK)
    assert create(client, env={"A": "b"}) == 12345678
    create(client, image_login="-u me -p tok ghcr.io")
    plain, with_login = (json.loads(c.request.body) for c in responses.calls)
    assert plain == {"client_id": "me", "image": "img:1", "runtype": "args", "args": ["bash", "-c", "x"], "label": "lbl", "disk": 20,
                     "env": {**{f"-p {p}:{p}": "1" for p in range(70000, 70020)}, "A": "b"}}
    assert with_login["image_login"] == "-u me -p tok ghcr.io"


@responses.activate
def test_destroy_takes_an_instance_that_is_gone_as_success_and_a_refusal_as_an_error(client):
    responses.delete(f"{BASE_URL}/instances/1/", json={"success": True})
    responses.delete(f"{BASE_URL}/instances/2/", status=404, json={"error": "gone"})
    responses.delete(f"{BASE_URL}/instances/3/", json={"success": False, "msg": "busy"})
    client.destroy_instance(1)
    client.destroy_instance(2)
    with pytest.raises(VastError):
        client.destroy_instance(3)


@responses.activate
def test_429_5xx_and_connection_errors_retry_with_growing_backoff_and_jitter(client, sleeps):
    responses.get(f"{BASE_URL}/instances/", status=429)
    responses.get(f"{BASE_URL}/instances/", status=503)
    responses.get(f"{BASE_URL}/instances/", body=requests.ConnectionError("boom"))
    responses.get(f"{BASE_URL}/instances/", json={"instances": [{"id": 1}]})
    assert client.list_instances() == [{"id": 1}]
    assert sleeps == [1.5, 3.0, 6.0]


@responses.activate
@pytest.mark.parametrize("answer, status, calls", [
    ({"status": 500}, 500, 5), ({"body": requests.ConnectionError("boom")}, None, 5), ({"status": 401}, 401, 1), ({"status": 404}, 404, 1)])
def test_a_read_that_keeps_failing_ends_with_an_error(client, sleeps, answer, status, calls):
    responses.get(f"{BASE_URL}/instances/", **answer)
    with pytest.raises(VastError) as e:
        client.list_instances()
    assert e.value.status == status and len(responses.calls) == calls and sum(sleeps) <= 30


@responses.activate
def test_a_search_that_vast_answers_with_404_is_an_error(client):
    responses.post(f"{BASE_URL}/bundles/", status=404)
    with pytest.raises(VastError):
        client.search_offers({})


@responses.activate
@pytest.mark.parametrize("answer", [{"status": 502}, {"body": requests.ConnectionError("boom")}])
def test_a_create_retries_a_429_but_nothing_that_can_have_rented_the_offer(client, answer):
    responses.put(f"{BASE_URL}/asks/1/", status=429)
    responses.put(f"{BASE_URL}/asks/1/", **answer)
    responses.put(f"{BASE_URL}/asks/1/", json=CREATE_OK)
    with pytest.raises(VastError):
        create(client)
    assert len(responses.calls) == 2


@responses.activate
@pytest.mark.parametrize("answer", [{"status": 404}, {"json": {"success": False, "new_contract": 5}}, {"json": {"success": True}}])
def test_a_create_that_rented_nothing_is_an_error(client, answer):
    responses.put(f"{BASE_URL}/asks/1/", **answer)
    with pytest.raises(VastError):
        create(client)


@responses.activate
def test_every_call_has_a_timeout(client):
    responses.post(f"{BASE_URL}/bundles/", json={"offers": []})
    responses.put(f"{BASE_URL}/asks/1/", json=CREATE_OK)
    responses.get(f"{BASE_URL}/instances/", json={"instances": []})
    responses.delete(f"{BASE_URL}/instances/1/", json={"success": True})
    client.search_offers({})
    create(client)
    client.list_instances()
    client.destroy_instance(1)
    assert [c.request.req_kwargs["timeout"] for c in responses.calls] == [30] * 4


# --- secrets: the account key, the instance key, the join token and the registry token stay out of errors and logs ---------

@responses.activate
def test_the_account_key_and_the_instance_key_never_leak(client, caplog):
    caplog.set_level(logging.DEBUG)
    texts = []
    responses.put(f"{BASE_URL}/asks/1/", json=CREATE_OK)
    responses.put(f"{BASE_URL}/asks/2/", status=400, json={"success": False, "instance_api_key": SECRET, "msg": "x"})
    responses.put(f"{BASE_URL}/asks/3/", json={"success": False, "instance_api_key": SECRET, "error": "no_such_ask"})
    responses.put(f"{BASE_URL}/asks/4/", status=500, body=f'{{"instance_api_key": "{SECRET}"}}')
    responses.put(f"{BASE_URL}/asks/5/", body=requests.ConnectionError(f"Bearer ACCOUNTKEY {SECRET}"))
    responses.put(f"{BASE_URL}/asks/6/", status=400, body='{"detail": "bad Bearer ACCOUNTKEY sent"}')
    create(client, 1)
    for offer in (2, 3, 4, 5, 6):
        with pytest.raises(VastError) as e:
            create(client, offer)
        texts += [str(e.value), repr(e.value), str(e.value.__cause__), str(e.value.__context__)]
    everything = "\n".join(texts) + caplog.text
    assert "no_such_ask" in everything and "rented offer 1" in everything
    assert SECRET not in everything and "ACCOUNTKEY" not in everything


@responses.activate
def test_error_body_is_redacted_before_truncation(client):
    body = json.dumps({"pad": "x" * 265, "instance_api_key": SECRET})
    assert body.index(SECRET) < 300 < body.index(SECRET) + len(SECRET)  # the secret straddles char 300
    responses.get(f"{BASE_URL}/instances/", status=400, body=body)
    with pytest.raises(VastError) as e:
        client.list_instances()
    assert "xxxx" in str(e.value) and body[body.index(SECRET):300] not in str(e.value)


ODD_TOKEN = "tok\"en'\\&+/=:$é-123"  # each character that JSON, HTML-safe JSON or a Python repr can escape
LOGIN = f"-u me -p {ODD_TOKEN} docker.io"
JOIN_TOKEN = "d4" * 32


@responses.activate
@pytest.mark.parametrize("status, body", [
    (400, f"bad env line RAYVAST_JOIN_TOKEN={JOIN_TOKEN} rejected"),
    (400, f"bad login {LOGIN}"),
    (400, json.dumps({"token": ODD_TOKEN}).replace("&", "\\u0026")),  # HTML-safe JSON
    (400, f"bad login -u me -p {ODD_TOKEN[:10]}..."),
    (400, "x" * 295 + ODD_TOKEN),  # the token starts before the end of the 300 characters that the error shows
    (200, json.dumps({"success": False, "msg": json.dumps({"image_login": LOGIN})})),
])
def test_a_create_error_that_echoes_a_secret_of_the_request_is_hidden_whole(client, caplog, status, body):
    caplog.set_level(logging.DEBUG)
    responses.put(f"{BASE_URL}/asks/1/", status=status, body=body)
    with pytest.raises(VastError) as e:
        create(client, env={"RAYVAST_JOIN_TOKEN": JOIN_TOKEN, "RAYVAST_CLUSTER": "c1"}, image_login=LOGIN)
    assert str(e.value) == "PUT /asks/1/: " + ("HTTP 400: " if status == 400 else "") + "<hidden: the text holds a secret>"
    assert ODD_TOKEN[:4] not in caplog.text and JOIN_TOKEN not in caplog.text


@responses.activate
def test_a_create_error_without_a_secret_stays_unchanged(client):
    body = json.dumps({"msg": 'no "disk" for -u me'})
    responses.put(f"{BASE_URL}/asks/1/", status=400, body=body)
    with pytest.raises(VastError) as e:
        create(client, image_login=LOGIN)
    assert "\\" in body and str(e.value) == f"PUT /asks/1/: HTTP 400: {body}"


@pytest.mark.parametrize("login, parsed", [
    ("-u  me\t-p tok registry.example.com:5000", ("me", "tok", "registry.example.com:5000")),
    (LOGIN, ("me", ODD_TOKEN, "docker.io")),
])
def test_an_image_login_gives_user_token_and_registry(login, parsed):
    assert parse_image_login(login) == parsed


@pytest.mark.parametrize("login", [
    "", "HUSHHUSH", "-u me -p HUSHHUSH", "-u me -p HUSHHUSH docker.io extra", "docker login -u me -p HUSHHUSH docker.io",
    "-u AWS -p  HUSHHUSH.amazonaws.com",  # an empty token: the registry must not take its place
    "-p HUSHHUSH -u me docker.io", "-u -me -p HUSHHUSH docker.io", "-u me -p -HUSHHUSH docker.io", "-u me -p HUSHHUSH --password-stdin",
])
def test_an_image_login_that_does_not_parse_is_an_error_that_does_not_show_it(login):
    with pytest.raises(ValueError, match="-u <user> -p <token> <registry>") as e:
        parse_image_login(login)
    assert "HUSH" not in str(e.value)


@pytest.mark.live
def test_live_search_offers_returns_offers():
    key = os.environ.get("VAST_API_KEY") or pathlib.Path("~/.config/vastai/vast_api_key").expanduser().read_text().strip()
    offers = VastClient(key).search_offers({"num_gpus": {"eq": 0}, "rentable": {"eq": True}}, limit=3)
    assert offers and "dph_total" in offers[0]

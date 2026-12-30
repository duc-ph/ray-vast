import hashlib
import os
import stat
import subprocess
from datetime import datetime, timedelta, timezone

import pytest
from cryptography import x509

from ray_vast import pki

HEAD_IP = "203.0.113.10"
NODE_IP = "198.51.100.7"
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def ca():
    return pki.make_ca(now=T0)


def extension(cert_pem, kind):
    return x509.load_pem_x509_certificate(cert_pem).extensions.get_extension_for_class(kind).value


def sans(cert_pem):
    names = extension(cert_pem, x509.SubjectAlternativeName)
    return [str(n) for kind in (x509.IPAddress, x509.UniformResourceIdentifier) for n in names.get_values_for_type(kind)]


@pytest.mark.parametrize("ip, instance_id, names", [
    (HEAD_IP, None, [HEAD_IP, "127.0.0.1"]), (NODE_IP, 42, [NODE_IP, "127.0.0.1", "rayvast:instance/42"])], ids=["head", "node"])
def test_a_cert_names_its_owner_and_passes_the_strict_x509_checks(ca, tmp_path, ip, instance_id, names):
    """Python 3.13 and later turn these checks on in `ssl.create_default_context()`, which the worker uses."""
    cert, _ = pki.make_leaf(*ca, ip, now=T0, instance_id=instance_id)
    assert sans(cert) == names
    (tmp_path / "ca.pem").write_bytes(ca[0])
    (tmp_path / "cert.pem").write_bytes(cert)
    for purpose in ("sslserver", "sslclient"):  # Ray uses each cert for both sides
        result = subprocess.run(
            ["openssl", "verify", "-x509_strict", "-purpose", purpose, "-CAfile", str(tmp_path / "ca.pem"),
             "-attime", str(int(T0.timestamp()) + 86400), str(tmp_path / "cert.pem")],
            capture_output=True, text=True, check=False,
        )
        assert result.returncode == 0, result.stderr


def test_a_worker_cert_cannot_sign_other_certs(ca):
    leaf, _ = pki.make_leaf(*ca, NODE_IP, now=T0)
    assert extension(leaf, x509.BasicConstraints).ca is False
    assert extension(ca[0], x509.BasicConstraints).path_length == 0


def test_fingerprint_matches_openssl_der_sha256(ca):
    der = subprocess.run(["openssl", "x509", "-outform", "DER"], input=ca[0], capture_output=True, check=True).stdout
    assert pki.ca_fingerprint(ca[0]) == hashlib.sha256(der).hexdigest()


def test_certs_live_365_days_from_5_minutes_ago_and_a_leaf_never_outlives_its_ca(ca):
    leaf, _ = pki.make_leaf(*ca, NODE_IP, now=T0)
    for pem in (ca[0], leaf):
        cert = x509.load_pem_x509_certificate(pem)
        # A worker clock that runs slow must still accept a fresh cert.
        assert (cert.not_valid_before_utc, cert.not_valid_after_utc) == (T0 - timedelta(minutes=5), T0 + timedelta(days=365))
    late, _ = pki.make_leaf(*ca, NODE_IP, now=T0 + timedelta(days=300))
    assert x509.load_pem_x509_certificate(late).not_valid_after_utc == T0 + timedelta(days=365)


def test_expiry_warning_covers_the_last_14_days_and_the_time_after_the_expiry(ca):
    warning = lambda **age: pki.expiry_warning(ca[0], now=T0 + timedelta(**age))
    assert warning(days=351, seconds=-1) is None
    assert "expires on 2027-01-01" in warning(days=351) and "ray-vast down" in warning(days=351)
    assert "expired on 2027-01-01" in warning(days=365)


def test_write_head_files_keeps_the_keys_and_the_token_private(tmp_path):
    directory = tmp_path / "new"
    ca_cert, token = pki.write_head_files(directory, HEAD_IP, now=T0)
    modes = {p.name: oct(stat.S_IMODE(os.stat(p).st_mode)) for p in directory.iterdir()}
    assert modes == {"ca.pem": "0o644", "head.pem": "0o644", "ca.key": "0o600", "head.key": "0o600", "token": "0o600"}
    assert stat.S_IMODE(os.stat(directory).st_mode) == 0o700
    assert sans((directory / "head.pem").read_bytes()) == [HEAD_IP, "127.0.0.1"]
    assert (ca_cert, token) == ((directory / "ca.pem").read_bytes(), (directory / "token").read_text())
    assert len(bytes.fromhex(token)) == 32 and token != pki.make_token()

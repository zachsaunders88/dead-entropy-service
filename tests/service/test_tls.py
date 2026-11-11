"""dead-service over TLS and mTLS, with a CA made for the test."""

import datetime
import ipaddress
import os
import socket
import subprocess
import sys
import time

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from dead.client.transport import DeadClient, DeadUnavailable


def _cert(name, issuer_key, issuer_name, key, ca=False, server=False):
    now = datetime.datetime.now(datetime.timezone.utc)
    builder = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)]))
        .issuer_name(issuer_name or x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)]))
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
        # 3.13+ verifies strictly and wants the key ids
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(issuer_key.public_key()), critical=False)
    )
    if ca:
        builder = builder.add_extension(
            x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
    if server:
        builder = builder.add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False
        ).add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
    elif not ca:
        builder = builder.add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False)
    return builder.sign(issuer_key, hashes.SHA256())


def _write(path, cert, key):
    path.with_suffix(".crt").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    path.with_suffix(".key").write_bytes(
        key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    return str(path.with_suffix(".crt")), str(path.with_suffix(".key"))


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    d = tmp_path_factory.mktemp("pki")
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca = _cert("test ca", ca_key, None, ca_key, ca=True)
    out = dict(ca=_write(d / "ca", ca, ca_key)[0])
    for name, server in (("server", True), ("member", False)):
        key = ec.generate_private_key(ec.SECP256R1())
        out[name] = _write(d / name, _cert(name, ca_key, ca.subject, key, server=server), key)
    return out


def _serve_tls(port, *flags):
    env = dict(os.environ, PYTHONPATH=os.getcwd())
    proc = subprocess.Popen(
        [sys.executable, "-m", "dead.service", "--port", str(port), *flags],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.1)
    return proc, f"https://127.0.0.1:{port}"


@pytest.fixture
def tls_dead(pki):
    cert, key = pki["server"]
    proc, url = _serve_tls(8017, "--ssl-certfile", cert, "--ssl-keyfile", key)
    yield url
    proc.terminate()
    proc.wait(timeout=5)


@pytest.fixture
def mtls_dead(pki):
    cert, key = pki["server"]
    proc, url = _serve_tls(8018, "--ssl-certfile", cert, "--ssl-keyfile", key, "--ssl-ca-certs", pki["ca"])
    yield url
    proc.terminate()
    proc.wait(timeout=5)


def test_tls_checks_deads_certificate(tls_dead, pki):
    client = DeadClient(tls_dead, verify=pki["ca"])
    assert client.health()["status"] == "healthy"
    client.close()  # else shutdown waits on the idle TLS connection
    with pytest.raises(DeadUnavailable):
        DeadClient(tls_dead).health()  # the system store doesn't know the test CA


def test_mtls_needs_a_client_certificate(mtls_dead, pki):
    member = DeadClient(mtls_dead, verify=pki["ca"], cert=pki["member"])
    assert member.health()["status"] == "healthy"
    assert member.epoch_key("s")["key"]
    member.close()
    with pytest.raises(DeadUnavailable):
        DeadClient(mtls_dead, verify=pki["ca"]).health()


def test_ca_without_a_server_certificate_is_refused():
    out = subprocess.run(
        [sys.executable, "-m", "dead.service", "--ssl-ca-certs", "ca.crt"], capture_output=True, text=True
    )
    assert out.returncode == 2 and "needs --ssl-certfile" in out.stderr

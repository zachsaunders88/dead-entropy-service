import argparse

from .app import serve_forever


def main():
    p = argparse.ArgumentParser(prog="dead-service")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--ssl-certfile", help="serve HTTPS with this certificate (PEM)")
    p.add_argument("--ssl-keyfile", help="its private key, if not in the certificate file")
    p.add_argument("--ssl-ca-certs", help="require client certificates signed by this CA (mTLS)")
    a = p.parse_args()
    if a.ssl_ca_certs and not a.ssl_certfile:
        p.error("--ssl-ca-certs needs --ssl-certfile")
    serve_forever(a.host, a.port, a.ssl_certfile, a.ssl_keyfile, a.ssl_ca_certs)


if __name__ == "__main__":
    main()

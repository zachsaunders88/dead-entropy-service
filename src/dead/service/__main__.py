import argparse

from .app import serve_forever


def main():
    p = argparse.ArgumentParser(prog="dead-service")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    a = p.parse_args()
    serve_forever(a.host, a.port)


if __name__ == "__main__":
    main()

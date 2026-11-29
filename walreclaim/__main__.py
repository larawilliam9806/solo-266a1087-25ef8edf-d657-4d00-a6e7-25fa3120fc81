"""Entry point: ``python -m walreclaim`` starts the local reclaim console."""

from __future__ import annotations

import os

from .app import create_app


def main() -> None:
    host = os.environ.get("WALRECLAIM_HOST", "0.0.0.0")
    port = int(os.environ.get("WALRECLAIM_PORT", "8080"))
    create_app().run(host=host, port=port, threaded=True)


if __name__ == "__main__":
    main()

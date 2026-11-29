"""Production-ish entrypoint: waitress serving the Flask app."""

from __future__ import annotations

import os
import signal

from waitress import serve

from .config import Settings
from .web import create_app


def main() -> None:
    settings = Settings.from_env()
    app = create_app(settings)
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    threads = int(os.environ.get("SERVER_THREADS", "8"))
    print(
        f"edge layer cache on http://{host}:{port} "
        f"(quota={settings.quota_bytes} bytes, data={settings.data_dir})",
        flush=True,
    )

    # Stop background copies and settle any disk swap before the process
    # exits, so a temp partial never outlives its job and a half-finished
    # swap cannot leave ambiguous control state.
    manager = app.extensions["cache_manager"]

    def _stop(signum, _frame):
        manager.shutdown(timeout=5.0)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    try:
        serve(app, host=host, port=port, threads=threads)
    finally:
        manager.shutdown(timeout=5.0)


if __name__ == "__main__":
    main()

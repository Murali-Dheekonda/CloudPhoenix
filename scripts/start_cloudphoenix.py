import socket
import subprocess
import sys
import time
import webbrowser

from pathlib import Path
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]


def find_free_port():

    for candidate in (8000, 0):

        with socket.socket() as probe:

            try:
                probe.bind(("127.0.0.1", candidate))
                return probe.getsockname()[1]

            except OSError:
                continue

    raise RuntimeError("No available port")


def main():

    port = find_free_port()
    url = f"http://127.0.0.1:{port}"

    print(f"Starting CloudPhoenix on port {port}...")

    server = subprocess.Popen(
        [
            sys.executable,
            "-m", "uvicorn",
            "src.api:app",
            "--host", "127.0.0.1",
            "--port", str(port)
        ],
        cwd=ROOT
    )

    try:
        for _ in range(100):

            if server.poll() is not None:
                raise RuntimeError("Backend failed to start")

            try:
                with urlopen(url, timeout=0.5) as response:
                    if "text/html" in response.headers.get(
                        "Content-Type", ""
                    ):
                        break

            except OSError:
                pass

            time.sleep(0.2)

        else:
            raise RuntimeError("Dashboard startup timed out")

        webbrowser.open(url)

        print(f"CloudPhoenix is ready: {url}")

        server.wait()

    except KeyboardInterrupt:
        print("Stopping CloudPhoenix...")

    finally:
        if server.poll() is None:
            server.terminate()
            server.wait()


if __name__ == "__main__":
    main()

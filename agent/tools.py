import json
import socket
import subprocess
from pathlib import Path


def read_code(file_name: str) -> str:
    """Read a pipeline code file from the dags folder, with line numbers."""
    print(f"  [tool] read_code({file_name})")
    path = Path("dags") / Path(file_name).name
    if not path.is_file():
        return f"Not found. Available: {[p.name for p in Path('dags').glob('*.py')]}"
    lines = path.read_text(encoding="utf-8").splitlines()
    return "\n".join(f"{i}: {line}" for i, line in enumerate(lines, 1))


def show_data(file_name: str) -> str:
    """Show the structure of a JSON or CSV file in the data folder."""
    print(f"  [tool] show_data({file_name})")
    path = Path("data") / Path(file_name).name
    if not path.is_file():
        return f"Not found. Available: {[p.name for p in Path('data').glob('*.*')]}"
    text = path.read_text(encoding="utf-8")
    if path.suffix == ".json":
        data = json.loads(text)
        return json.dumps({key: list(value) for key, value in data.items()})
    return "\n".join(text.splitlines()[:5])


def recent_changes(file_name: str) -> str:
    """Show unsaved edits and the last 3 commits for a file in the dags folder."""
    print(f"  [tool] recent_changes({file_name})")
    path = f"dags/{Path(file_name).name}"

    def git(*args):
        return subprocess.run(
            ["git", *args, "--", path],
            capture_output=True, encoding="utf-8", errors="replace",
        ).stdout

    text = f"UNCOMMITTED:\n{git('diff', 'HEAD')}\nCOMMITS:\n{git('log', '-3', '-p')}"
    return text[:8000]


def check_host(host_name: str) -> str:
    """Check if a host name can be found, and if the internet works at all."""
    print(f"  [tool] check_host({host_name})")

    def found(host):
        try:
            socket.getaddrinfo(host, 443)
            return True
        except OSError:
            return False

    return json.dumps({
        "host_found": found(host_name),
        "internet_works": found("github.com"),
    })
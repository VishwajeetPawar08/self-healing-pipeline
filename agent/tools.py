import json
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
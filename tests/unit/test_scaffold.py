from pathlib import Path
from tomllib import loads

import pyredisearch


def test_package_and_contracts() -> None:
    root = Path(__file__).resolve().parents[2]
    project = loads((root / "pyproject.toml").read_text())["project"]
    assert project["dependencies"] == []
    assert project["version"] == pyredisearch.__version__
    for name in ("aof-format", "resp2-protocol", "search-query-dsl"):
        assert (root / "contracts" / f"{name}.md").read_text().startswith("# ")

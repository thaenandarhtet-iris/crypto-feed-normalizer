import tomllib
from pathlib import Path

DEFAULT_PATH = Path(__file__).resolve().parents[2] / "config" / "feeds.toml"


def load_config(path: Path = DEFAULT_PATH) -> dict:
    with path.open("rb") as f:
        return tomllib.load(f)

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from recorder import config as config_mod  # noqa: E402


@pytest.fixture
def make_cfg(tmp_path):
    def _make(**overrides):
        base = {"paths": {"data_dir": str(tmp_path / "data"), "envs_dir": str(tmp_path / "envs")}}
        return config_mod.load(path=tmp_path / "absent.toml", overrides=config_mod._merge(base, overrides))
    return _make


@pytest.fixture
def is_complete_gzip():
    """True once a gzip file is finished (closed): a strict read raises EOFError on an open one."""
    import gzip

    def _check(path) -> bool:
        try:
            with gzip.open(path, "rb") as f:
                f.read()
            return True
        except EOFError:
            return False
    return _check

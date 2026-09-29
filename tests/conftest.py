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

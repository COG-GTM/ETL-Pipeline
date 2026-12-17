import os

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLE_DATA_DIR = os.path.join(REPO_ROOT, "demo", "sample_data")


@pytest.fixture
def sample_path():
    def _path(*parts):
        return os.path.join(SAMPLE_DATA_DIR, *parts)

    return _path

"""Every test run gets a fresh, temporary SQLite database."""
import os
import tempfile

import pytest

_tmp = tempfile.mkdtemp()
os.environ["DATABASE_URL"] = f"sqlite:///{_tmp}/test.db"
os.environ["DATA_DIR"] = f"{_tmp}/data"


@pytest.fixture
def client():
    import main
    from common import INTERNAL_TOKEN, Base, engine
    from fastapi.testclient import TestClient

    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    if hasattr(main, "DATA_DIR"):
        main.DATA_DIR.mkdir(parents=True, exist_ok=True)
    return TestClient(main.app, headers={"X-Internal-Token": INTERNAL_TOKEN})

import time
from unittest.mock import MagicMock

import pytest

from ibapi_wrapper import ibstore
from ibapi_wrapper.ibstore import IBApi, IBStore


@pytest.fixture(autouse=True)
def reset_singleton():
    IBStore._singleton = None
    yield
    IBStore._singleton = None


def fake_ibapi(run):
    def make(store, debug):
        conn = MagicMock(spec=IBApi)
        conn.isConnected.return_value = True
        conn.run.side_effect = lambda: run(store)
        return conn

    return make


def test_store_waits_for_next_valid_id(monkeypatch):
    monkeypatch.setattr(
        ibstore,
        "IBApi",
        fake_ibapi(lambda store: (time.sleep(0.2), store.nextValidId(7))),
    )

    store = IBStore(clientId=1)
    store.start()

    assert store.nextOrderId() == 7


def test_store_start_raises_without_next_valid_id(monkeypatch):
    monkeypatch.setattr(ibstore, "IBApi", fake_ibapi(lambda store: None))
    store = IBStore(clientId=1, readytimeout=0.1)

    with pytest.raises(ConnectionError):
        store.start()

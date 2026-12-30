import time
from decimal import Decimal
from unittest.mock import MagicMock, call

import pytest
from ibapi.contract import Contract
from ibapi.execution import Execution

from ibapi_wrapper import ibstore
from ibapi_wrapper.ibbroker import IBBroker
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


@pytest.fixture
def store(monkeypatch):
    monkeypatch.setattr(ibstore, "IBApi", fake_ibapi(lambda store: None))
    store = IBStore(clientId=1)
    store.broker = MagicMock(spec=IBBroker)
    return store


@pytest.fixture
def fill():
    execution = Execution()
    execution.execId = "0002be7d.6b11c438.01.01"
    execution.orderId = 4
    execution.side = "BOT"
    execution.shares = Decimal(1)
    execution.cumQty = Decimal(1)
    execution.price = 25.72
    return execution


def test_a_requested_fill_reaches_strategies_but_not_the_position(store, fill):
    store.reqExecutions()
    [request] = store.conn.reqExecutions.call_args_list
    req_id, execution_filter = request.args

    store.execDetails(req_id, Contract(), fill)

    assert store.get_notifications() == [(fill, (), {})]
    assert store.broker.push_execution.call_args_list == []
    assert execution_filter.clientId == 1


@pytest.mark.parametrize("live_req_id", [-1, 0])
def test_a_live_fill_reaches_strategies_and_the_position(store, fill, live_req_id):
    store.execDetails(live_req_id, Contract(), fill)

    assert store.get_notifications() == [(fill, (), {})]
    assert store.broker.push_execution.call_args_list == [call(fill)]

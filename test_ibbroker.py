from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import backtrader as bt
import pytest
from backtrader import Order
from ibapi.commission_and_fees_report import CommissionAndFeesReport
from ibapi.contract import Contract
from ibapi.order import Order as ApiOrder
from ibapi.order_state import OrderState

from ibapi_wrapper.ibbroker import IBBroker
from ibapi_wrapper.ibdata import IBData
from ibapi_wrapper.ibstore import IBStore


CANCELLED = SimpleNamespace(orderId=2, status="Cancelled", filled=0)


@pytest.fixture
def broker():
    broker = IBBroker()
    broker.ib = MagicMock(spec=IBStore)
    broker.ib.clientId = 13
    broker.ib.data_is_lost.return_value = False
    data = MagicMock(spec=IBData)
    data.__len__.return_value = 1
    data.tradecontract = Contract()
    data.datetime = MagicMock(spec=bt.LineBuffer)
    broker.cerebro = MagicMock(spec=bt.Cerebro)
    broker.cerebro.datas = [data]
    broker.cerebro.runningstrats = [MagicMock(spec=bt.Strategy)]
    return broker


@pytest.fixture
def sell_2_at_2_50():
    order = ApiOrder()
    order.clientId = 13
    order.action = "SELL"
    order.totalQuantity = Decimal(2)
    order.orderType = "LMT"
    order.lmtPrice = 2.5
    order.tif = "GTC"
    order.orderRef = "posplan_K4t9ZwX2bM/1"
    state = OrderState()
    state.status = "Submitted"
    return SimpleNamespace(
        orderId=2, contract=Contract(), order=order, orderState=state
    )


def test_open_order_is_rebuilt_from_ibs_message(broker, sell_2_at_2_50):
    broker.rebuild_iborder_from_open_order(sell_2_at_2_50)

    order = broker.get_notification()
    assert (order.orderId, order.size, order.price) == (2, -2, 2.5)
    assert (order.status, order.orderRef) == (Order.Accepted, "posplan_K4t9ZwX2bM/1")
    assert order.p.simulated is False


def test_a_fill_on_a_rebuilt_order_updates_a_trade(broker, sell_2_at_2_50):
    broker.rebuild_iborder_from_open_order(sell_2_at_2_50)
    order = broker.get_notification()
    trade = bt.Trade(data=broker.cerebro.datas[0])

    trade.update(order, -2, 2.5, 5.0, 0.0, 0.0, comminfo=order.comminfo)

    assert (trade.size, trade.value) == (-2, 5.0)


def test_a_commission_report_for_an_unknown_fill_is_ignored(broker, caplog):
    report = CommissionAndFeesReport()
    report.execId = "0002be7d.6b11c438.01.01"

    broker.push_commission_and_fees_report(report)

    assert caplog.records == []


def test_open_orders_reach_strategies_with_the_first_bar(broker, sell_2_at_2_50):
    [data] = broker.cerebro.datas
    data.__len__.return_value = 0
    broker.push_openorder(sell_2_at_2_50)
    broker.next()
    before_the_first_bar = broker.get_notification()
    broker.push_orderstatus(CANCELLED)
    broker.next()

    data.__len__.return_value = 1
    broker.next()

    assert before_the_first_bar is None
    assert broker.get_notification().status == Order.Accepted
    assert broker.get_notification().status == Order.Cancelled
    assert broker.get_notification() is None

import queue
from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest

from ibapi_wrapper.ibdata import IBData


@pytest.fixture
def backfilling_feed():
    return SimpleNamespace(
        _name="underlying",
        _historical_ended=False,
        _historical_get_data=False,
        _qcheck=5.0,
        p=SimpleNamespace(historical=False, backfilltimeout=30.0),
        logger=MagicMock(),
        qhist=MagicMock(spec=queue.Queue),
    )


def test_backfill_waits_backfilltimeout_and_names_the_feed(backfilling_feed):
    backfilling_feed.qhist.get.side_effect = queue.Empty

    with pytest.raises(TimeoutError, match="underlying: no backfill data in 30 s"):
        IBData._load_histrial_data(backfilling_feed)

    assert backfilling_feed.qhist.get.call_args_list == [call(timeout=30.0)]


def test_historical_download_still_waits_qcheck(backfilling_feed):
    backfilling_feed.p.historical = True
    backfilling_feed._historical_get_date_time = None
    backfilling_feed.qhist.get.side_effect = queue.Empty

    IBData._load_histrial_data(backfilling_feed)

    assert backfilling_feed.qhist.get.call_args_list == [call(timeout=5.0)]

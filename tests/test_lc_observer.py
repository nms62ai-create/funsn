import asyncio

import pytest

from core.lc_observer import FundingEventObserver
from storage.models import FundingRate
from executor.lc_state import LadderOrderState, ShadowPosition


def test_shadow_position_updates_vwap_from_inferred_ladder_fills():
    shadow = ShadowPosition()
    top_order = LadderOrderState(price=98.8, quantity=0.2)
    bottom_order = LadderOrderState(price=98.0, quantity=0.5)

    assert shadow.apply_inferred_fill(top_order) is True
    assert shadow.apply_inferred_fill(top_order) is False
    assert shadow.apply_inferred_fill(bottom_order) is True

    assert top_order.inferred_filled is True
    assert bottom_order.inferred_filled is True
    assert shadow.inferred_qty == 0.7
    assert shadow.inferred_value == 68.76
    assert shadow.vwap == pytest.approx(98.22857142857143)


def test_shadow_position_reconcile_adopts_exchange_state():
    shadow = ShadowPosition()
    shadow.reconcile(position_qty=0.6, entry_price=97.5)

    assert shadow.confirmed_qty == 0.6
    assert shadow.confirmed_entry_price == 97.5


class _FakeObserverDb:
    def __init__(self):
        self.saved = []

    async def save_observation(self, observation):
        self.saved.append(observation)
        return len(self.saved)


class _FakeTapeExchange:
    def __init__(self, trades):
        self.trades = list(trades)
        self.connect_calls = []
        self.disconnect_calls = []

    async def connect_market_trades(self, symbol: str, callback):
        self.connect_calls.append(symbol)
        for trade in self.trades:
            await callback(trade)

    async def disconnect_market_trades(self, symbol: str):
        self.disconnect_calls.append(symbol)


def test_observer_builds_window_metrics_and_persists_observation():
    async def scenario():
        db = _FakeObserverDb()
        observer = FundingEventObserver(db)
        rate = FundingRate(
            symbol="BTCUSDT",
            exchange="binance",
            rate=-0.02,
            next_funding_time=1_712_761_200_000,
            mark_price=100.0,
            timestamp=1_712_761_190_000,
        )
        t0_ms = rate.next_funding_time
        trades = [
            {"price": 100.0, "timestamp": t0_ms - 150, "side": "Buy"},
            {"price": 99.2, "timestamp": t0_ms + 900, "side": "Sell"},
            {"price": 98.0, "timestamp": t0_ms + 1800, "side": "Sell"},
            {"price": 99.0, "timestamp": t0_ms + 4200, "side": "Buy"},
            {"price": 97.5, "timestamp": t0_ms + 9000, "side": "Sell"},
            {"price": 99.5, "timestamp": t0_ms + 12500, "side": "Buy"},
            {"price": 97.0, "timestamp": t0_ms + 21000, "side": "Sell"},
            {"price": 99.8, "timestamp": t0_ms + 26000, "side": "Buy"},
            {"price": 96.5, "timestamp": t0_ms + 45000, "side": "Sell"},
            {"price": 100.5, "timestamp": t0_ms + 52000, "side": "Buy"},
        ]

        observation = await observer.record_observation(rate, trades)

        assert len(db.saved) == 1
        assert observation.reference_price == 100.0
        assert observation.low_5s == 98.0
        assert observation.low_5s_ms == 1800
        assert observation.rebound_5s_high == 99.0
        assert observation.rebound_5s_ms == 4200
        assert observation.low_15s == 97.5
        assert observation.low_30s == 97.0
        assert observation.low_60s == 96.5
        assert observation.drop_5s_multiple == pytest.approx(1.0)
        assert observation.drop_15s_multiple == pytest.approx(1.25)
        assert observation.drop_30s_multiple == pytest.approx(1.5)
        assert observation.drop_60s_multiple == pytest.approx(1.75)
        assert observation.rebound_60s_high == 100.5
        assert observation.rebound_60s_ms == 52000

    asyncio.run(scenario())


def test_observer_only_tracks_binance_events_below_threshold():
    observer = FundingEventObserver(_FakeObserverDb(), min_funding_rate=-0.01)

    assert observer.should_observe(FundingRate(
        symbol="BTCUSDT",
        exchange="binance",
        rate=-0.02,
        next_funding_time=0,
        mark_price=100.0,
    )) is True
    assert observer.should_observe(FundingRate(
        symbol="ETHUSDT",
        exchange="binance",
        rate=-0.009,
        next_funding_time=0,
        mark_price=100.0,
    )) is False
    assert observer.should_observe(FundingRate(
        symbol="BTCUSDT",
        exchange="bybit",
        rate=-0.02,
        next_funding_time=0,
        mark_price=100.0,
    )) is False


def test_observation_service_schedules_each_binance_event_once():
    async def scenario():
        from core.lc_observer import FundingObservationService

        rate = FundingRate(
            symbol="BTCUSDT",
            exchange="binance",
            rate=-0.02,
            next_funding_time=1_712_761_200_000,
            mark_price=100.0,
        )
        db = _FakeObserverDb()
        exchange = _FakeTapeExchange([
            {"price": 100.0, "timestamp": rate.next_funding_time - 50, "side": "Buy"},
            {"price": 98.0, "timestamp": rate.next_funding_time + 1000, "side": "Sell"},
            {"price": 99.0, "timestamp": rate.next_funding_time + 2000, "side": "Buy"},
        ])
        service = FundingObservationService(
            db=db,
            exchanges={"binance": exchange},
            pre_t0_seconds=5,
            post_t0_seconds=60,
        )
        service._sleep_until_ms = lambda *_args, **_kwargs: asyncio.sleep(0)

        await service.handle_funding_rates([rate, rate])
        await service.wait_for_all()

        assert exchange.connect_calls == ["BTCUSDT"]
        assert exchange.disconnect_calls == ["BTCUSDT"]
        assert len(db.saved) == 1

    asyncio.run(scenario())

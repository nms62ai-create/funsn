from dataclasses import dataclass

from core.adaptive_bridge import AdaptiveBridge
from storage.models import OrderBookDepthSnapshot


@dataclass
class _State:
    is_ready: bool = True
    vpin: float = 0.1
    sell_exhaustion_z: float = 0.0
    buy_exhaustion_z: float = 0.0
    pending_signals_count: int = 0
    buckets_filled: int = 0


class _FakeSdk:
    def __init__(self, state=None):
        self.registered = []
        self.trades = []
        self.books = []
        self._state = state or _State()

    def register_symbol(self, symbol: str):
        self.registered.append(symbol)

    def on_trade(self, tick):
        self.trades.append(tick)
        return None

    def on_book_update(self, snapshot):
        self.books.append(snapshot)

    def get_state(self, symbol: str):
        return self._state


def test_off_mode_never_blocks_and_does_not_require_sdk():
    bridge = AdaptiveBridge(mode="off")

    assert bridge.on_trade({"symbol": "BTCUSDT", "price": 100.0, "quantity": 1.0}) is None
    assert bridge.exit_guard("BTCUSDT") is None
    assert bridge.state("BTCUSDT") == {"mode": "off", "enabled": False}


def test_log_only_returns_state_but_never_exits():
    sdk = _FakeSdk(_State(sell_exhaustion_z=10.0))
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    assert bridge.exit_guard("BTCUSDT") is None
    assert bridge.state("BTCUSDT")["sell_exhaustion_z"] == 10.0


def test_guard_exits_on_aggressive_sell_continuation():
    sdk = _FakeSdk(_State(is_ready=True, sell_exhaustion_z=3.1))
    bridge = AdaptiveBridge(mode="guard", sdk=sdk, sell_z_exit_threshold=2.5)

    assert bridge.exit_guard("BTCUSDT") == "sdk_sell_flow_continuation"


def test_trade_mapping_uses_bybit_sell_as_buyer_maker():
    sdk = _FakeSdk()
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    bridge.on_trade({
        "symbol": "BTCUSDT",
        "price": 100.5,
        "quantity": 2.75,
        "side": "Sell",
        "timestamp": 1000,
    })

    tick = sdk.trades[0]
    assert tick.symbol == "BTCUSDT"
    assert tick.price == 100.5
    assert tick.quantity == 2.75
    assert tick.is_buyer_maker is True
    assert tick.timestamp == 1000


def test_depth_mapping_uses_top_book_for_obi():
    sdk = _FakeSdk()
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    bridge.on_book(OrderBookDepthSnapshot(
        symbol="BTCUSDT",
        bids=[(99.5, 10.0), (99.0, 20.0)],
        asks=[(100.0, 5.0), (100.5, 30.0)],
        timestamp=1000,
        depth=50,
    ))

    book = sdk.books[0]
    assert book.symbol == "BTCUSDT"
    assert book.best_bid == 99.5
    assert book.best_ask == 100.0
    assert book.bid_vol == 10.0
    assert book.ask_vol == 5.0

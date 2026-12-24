from datetime import date, timedelta

import pytest

from ashare_crawler.models.market import AdjustType, KlineBar, KlinePeriod
from ashare_crawler.services.cyq import calculate_cyq, calculate_cyq_records


def _make_bar(
    day_offset: int,
    *,
    open_: float,
    high: float,
    low: float,
    close: float,
    turnover_rate: float | None = 5.0,
    symbol: str = "600519.SH",
) -> KlineBar:
    return KlineBar(
        symbol=symbol,
        period=KlinePeriod.DAILY,
        adjust=AdjustType.QFQ,
        trade_date=date(2026, 1, 2) + timedelta(days=day_offset),
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=100000.0,
        amount=1000000.0,
        turnover_rate=turnover_rate,
        source="tencent",
    )


def test_cyq_uptrend_and_invariants():
    # Steady uptrend from 10 to ~25 over 60 bars -> most chips sit below the latest close
    bars = [
        _make_bar(
            i,
            open_=10.0 + i * 0.25,
            high=10.3 + i * 0.25,
            low=9.8 + i * 0.25,
            close=10.2 + i * 0.25,
            turnover_rate=4.0,
        )
        for i in range(60)
    ]

    result = calculate_cyq(bars, limit=10, window=60, bins=150, include_distribution=True)

    assert len(result.items) == 10
    assert result.data_quality.total_input_bars == 60
    assert result.data_quality.valid_turnover_bars == 60
    assert result.data_quality.missing_turnover_bars == 0
    assert result.data_quality.turnover_coverage == 1.0

    latest = result.items[-1]
    assert latest.benefit_part > 0.85
    assert latest.avg_cost < latest.close
    assert latest.cost_90_low <= latest.cost_70_low <= latest.cost_70_high <= latest.cost_90_high
    assert 0.0 <= latest.concentration_70 <= latest.concentration_90 <= 1.0
    assert result.distribution_date == latest.trade_date
    assert len(result.distribution) > 0
    assert sum(b.percent for b in result.distribution) == pytest.approx(1.0, abs=1e-3)


def test_cyq_downtrend_has_low_benefit_part():
    bars = [
        _make_bar(
            i,
            open_=30.0 - i * 0.25,
            high=30.3 - i * 0.25,
            low=29.8 - i * 0.25,
            close=29.9 - i * 0.25,
            turnover_rate=3.0,
        )
        for i in range(50)
    ]

    result = calculate_cyq(bars, limit=5, window=50, include_distribution=False)

    assert len(result.items) == 5
    assert result.items[-1].benefit_part < 0.15
    assert result.items[-1].avg_cost > result.items[-1].close
    assert result.distribution == []
    assert result.distribution_date is None


def test_cyq_flat_price_and_limit_up_bars():
    bars = [
        _make_bar(i, open_=15.0, high=15.0, low=15.0, close=15.0, turnover_rate=2.0)
        for i in range(10)
    ]

    result = calculate_cyq(bars, limit=5, window=30)

    assert len(result.items) == 5
    latest = result.items[-1]
    assert latest.avg_cost == pytest.approx(15.0, abs=1e-4)
    assert latest.cost_90_low == pytest.approx(15.0, abs=1e-4)
    assert latest.cost_90_high == pytest.approx(15.0, abs=1e-4)
    assert latest.concentration_90 == 0.0
    assert latest.benefit_part == 1.0


def test_cyq_handles_missing_and_extreme_turnover_rates():
    bars = [
        _make_bar(0, open_=10.0, high=11.0, low=9.5, close=10.5, turnover_rate=5.0),
        _make_bar(1, open_=10.5, high=11.5, low=10.0, close=11.0, turnover_rate=None),
        _make_bar(2, open_=11.0, high=12.0, low=10.5, close=11.5, turnover_rate=0.0),
        _make_bar(3, open_=11.5, high=12.5, low=11.0, close=12.0, turnover_rate=150.0),
    ]

    result = calculate_cyq(bars, limit=10, window=30)

    assert len(result.items) == 4
    assert result.data_quality.total_input_bars == 4
    assert result.data_quality.valid_turnover_bars == 2
    assert result.data_quality.missing_turnover_bars == 2
    assert result.data_quality.turnover_coverage == 0.5
    # Turnover > 100% is clamped to 100%, so on day 3 all chips reset to day 3's range [11.0, 12.5]
    assert 11.0 <= result.items[-1].avg_cost <= 12.5


def test_cyq_all_missing_turnover_returns_empty_items():
    bars = [
        _make_bar(i, open_=10.0, high=11.0, low=9.5, close=10.5, turnover_rate=None)
        for i in range(5)
    ]

    result = calculate_cyq(bars, limit=5, window=30)

    assert result.items == []
    assert result.distribution == []
    assert result.distribution_date is None
    assert result.data_quality.total_input_bars == 5
    assert result.data_quality.valid_turnover_bars == 0
    assert result.data_quality.turnover_coverage == 0.0


@pytest.mark.parametrize(
    ("kwargs", "name"),
    [
        ({"window": 0}, "window"),
        ({"bins": 1}, "bins"),
        ({"decay": -0.5}, "decay"),
        ({"limit": -1}, "limit"),
    ],
)
def test_cyq_rejects_out_of_range_parameters(kwargs, name):
    bars = [_make_bar(i, open_=10.0, high=11.0, low=9.5, close=10.5) for i in range(5)]

    with pytest.raises(ValueError, match=name):
        calculate_cyq(bars, **kwargs)


def test_cyq_empty_target_range_reports_input_quality():
    # 2026-01-10 is a Saturday: no bar falls inside the requested range, but input was supplied
    bars = [
        _make_bar(i, open_=10.0, high=11.0, low=9.5, close=10.5, turnover_rate=turnover_rate)
        for i, turnover_rate in enumerate([5.0, None, 5.0, 0.0])
    ]

    result = calculate_cyq(bars, start_date=date(2026, 1, 10), end_date=date(2026, 1, 11))

    assert result.items == []
    assert result.data_quality.total_input_bars == 4
    assert result.data_quality.valid_turnover_bars == 2
    assert result.data_quality.missing_turnover_bars == 2
    assert result.data_quality.turnover_coverage == 0.5


def test_cyq_empty_input():
    result = calculate_cyq([])
    assert result.items == []
    assert result.data_quality.total_input_bars == 0
    assert result.data_quality.turnover_coverage == 0.0


def test_calculate_cyq_records_outputs_per_day_distribution():
    bars = [
        _make_bar(
            i,
            open_=10.0 + i * 0.2,
            high=10.4 + i * 0.2,
            low=9.8 + i * 0.2,
            close=10.2 + i * 0.2,
            turnover_rate=4.0,
        )
        for i in range(15)
    ]
    start_d = bars[10].trade_date
    records = calculate_cyq_records(
        bars,
        symbol="600519.SH",
        adjust=AdjustType.QFQ,
        start_date=start_d,
        window=10,
        bins=50,
    )
    assert len(records) == 5
    assert records[0].summary.trade_date == start_d
    assert records[-1].summary.trade_date == bars[-1].trade_date
    assert all(len(r.distribution) > 0 for r in records)
    assert all(r.data_quality.total_input_bars == 10 for r in records)


@pytest.mark.parametrize(
    ("kwargs", "name"),
    [
        ({"window": 0}, "window"),
        ({"bins": 1}, "bins"),
        ({"decay": -0.5}, "decay"),
    ],
)
def test_calculate_cyq_records_rejects_out_of_range_parameters(kwargs, name):
    bars = [_make_bar(i, open_=10.0, high=11.0, low=9.5, close=10.5) for i in range(5)]

    with pytest.raises(ValueError, match=name):
        calculate_cyq_records(bars, symbol="600519.SH", adjust=AdjustType.QFQ, **kwargs)
    with pytest.raises(ValueError, match=name):
        calculate_cyq_records([], symbol="600519.SH", adjust=AdjustType.QFQ, **kwargs)


def test_calculate_cyq_rows_from_series_matches_reference():
    """Vectorized calculate_cyq_rows_from_series matches calculate_cyq_records field-for-field."""
    import json

    from ashare_crawler.services.cyq import calculate_cyq_rows_from_series

    start = date(2025, 1, 1)
    bars: list[KlineBar] = []
    for i in range(60):
        base = 10.0 + (i % 15) * 0.35 + (i // 15) * 0.2
        if i == 10:
            # Flat limit-up/down bar
            o = h = lo = c = base
        else:
            o = base - 0.1
            h = base + 0.45
            lo = base - 0.35
            c = base + 0.15
        tr = None if i in (0, 1, 25) else (2.5 + (i % 7) * 0.6)
        bars.append(
            KlineBar(
                symbol="000001.SZ",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.QFQ,
                trade_date=start + timedelta(days=i),
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=100000.0,
                amount=100000.0 * c,
                turnover_rate=tr,
                source="tencent",
            )
        )

    ref = calculate_cyq_records(
        bars,
        symbol="000001.SZ",
        adjust=AdjustType.QFQ,
        start_date=start,
        end_date=start + timedelta(days=59),
        window=30,
        bins=80,
        decay=1.0,
    )
    fast_rows, skipped = calculate_cyq_rows_from_series(
        symbol="000001.SZ",
        adjust="qfq",
        trade_dates=[b.trade_date for b in bars],
        opens=[b.open for b in bars],
        highs=[b.high for b in bars],
        lows=[b.low for b in bars],
        closes=[b.close for b in bars],
        turnover_rates=[b.turnover_rate for b in bars],
        start_date=start,
        end_date=start + timedelta(days=59),
        window=30,
        bins=80,
        decay=1.0,
    )

    assert skipped == [start, start + timedelta(days=1)]
    assert len(fast_rows) == len(ref)
    for rec, row in zip(ref, fast_rows, strict=True):
        assert row[0] == rec.symbol
        assert row[1] == rec.adjust.value
        assert row[2] == rec.summary.trade_date
        assert row[3] == pytest.approx(rec.summary.close, abs=1e-4)
        assert row[4] == pytest.approx(rec.summary.benefit_part, abs=1e-5)
        assert row[5] == pytest.approx(rec.summary.avg_cost, abs=1e-4)
        assert row[6] == pytest.approx(rec.summary.cost_90_low, abs=1e-4)
        assert row[7] == pytest.approx(rec.summary.cost_90_high, abs=1e-4)
        assert row[8] == pytest.approx(rec.summary.concentration_90, abs=1e-5)
        assert row[9] == pytest.approx(rec.summary.cost_70_low, abs=1e-4)
        assert row[10] == pytest.approx(rec.summary.cost_70_high, abs=1e-4)
        assert row[11] == pytest.approx(rec.summary.concentration_70, abs=1e-5)
        ref_dist = [[b.price, b.percent] for b in rec.distribution]
        fast_dist = json.loads(row[12])
        assert len(fast_dist) == len(ref_dist)
        assert row[13] == rec.data_quality.total_input_bars
        assert row[14] == rec.data_quality.valid_turnover_bars
        assert row[15] == rec.data_quality.missing_turnover_bars
        assert row[16] == rec.data_quality.turnover_coverage

from io import BytesIO

import pandas as pd

from scripts.build_futures_minute import aggregate_ticks


def test_aggregate_ticks_builds_minute_ohlcv_and_differences_cumulative_values():
    source = pd.DataFrame(
        {
            "InstrumentID": ["rb2501"] * 3,
            "UpdateTime": ["09:00:00", "09:00:30", "09:01:00"],
            "UpdateMillisec": [0, 0, 0],
            "LastPrice": [100, 101, 102],
            "Volume": [10, 15, 20],
            "Turnover": [1000, 1500, 2100],
            "OpenInterest": [50, 51, 52],
            "BidPrice1": [99, 100, 101],
            "BidVolume1": [1, 2, 3],
            "AskPrice1": [101, 102, 103],
            "AskVolume1": [4, 5, 6],
        }
    )
    buffer = BytesIO()
    source.to_csv(buffer, index=False)

    result = aggregate_ticks(buffer.getvalue(), "2025-01-02", ["rb"])

    assert len(result) == 2
    assert result.iloc[0]["open"] == 100
    assert result.iloc[0]["high"] == 101
    assert result.iloc[0]["close"] == 101
    assert result.iloc[0]["volume"] == 15
    assert result.iloc[1]["volume"] == 5
    assert result.iloc[1]["amount"] == 600
    assert result.iloc[0]["trade_date"] == pd.Timestamp("2025-01-02").date()

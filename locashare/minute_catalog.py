import os
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


CATALOG_COLUMNS = [
    "asset",
    "symbol",
    "exchange",
    "path",
    "file_size",
    "file_mtime_ns",
    "row_count",
    "min_timestamp",
    "max_timestamp",
]


def _file_metadata(path: Path, asset: str) -> dict[str, object]:
    parquet = pq.ParquetFile(path)
    row_count = parquet.metadata.num_rows
    min_timestamp = None
    max_timestamp = None
    timestamp_index = next(
        (i for i, name in enumerate(parquet.schema.names) if name == "timestamp"),
        None,
    )
    if timestamp_index is not None:
        mins = []
        maxs = []
        for row_group_index in range(parquet.metadata.num_row_groups):
            statistics = parquet.metadata.row_group(row_group_index).column(
                timestamp_index
            ).statistics
            if statistics is None or statistics.min is None or statistics.max is None:
                continue
            mins.append(pd.Timestamp(statistics.min).to_pydatetime())
            maxs.append(pd.Timestamp(statistics.max).to_pydatetime())
        if mins:
            min_timestamp = min(mins)
            max_timestamp = max(maxs)

    stat = path.stat()
    return {
        "asset": asset,
        "symbol": path.stem,
        "exchange": path.parent.name,
        "path": str(path.resolve()),
        "file_size": stat.st_size,
        "file_mtime_ns": stat.st_mtime_ns,
        "row_count": row_count,
        "min_timestamp": min_timestamp,
        "max_timestamp": max_timestamp,
    }


def build_minute_catalog(
    stock_dir: str | Path,
    etf_dir: str | Path,
    output_path: str | Path,
) -> pd.DataFrame:
    roots = [("stock", Path(stock_dir)), ("etf", Path(etf_dir))]
    records: list[dict[str, object]] = []
    for asset, root in roots:
        if not root.exists():
            continue
        for path in sorted(root.glob("*/*.parquet")):
            records.append(_file_metadata(path, asset))

    catalog = pd.DataFrame(records, columns=CATALOG_COLUMNS)
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{output.stem}.", suffix=".tmp", dir=output.parent
    )
    os.close(fd)
    temp_path = Path(temp_name)
    try:
        pq.write_table(pa.Table.from_pandas(catalog, preserve_index=False), temp_path)
        os.replace(temp_path, output)
    finally:
        temp_path.unlink(missing_ok=True)
    return catalog


def read_minute_catalog(path: str | Path) -> pd.DataFrame:
    catalog_path = Path(path)
    if not catalog_path.exists():
        return pd.DataFrame(columns=CATALOG_COLUMNS)
    return pq.read_table(catalog_path).to_pandas()

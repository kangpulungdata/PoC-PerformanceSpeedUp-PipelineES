import threading
import uuid
from typing import Dict, List, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.fs as pafs


class BufferedParquetS3Writer:
    """
    Buffered writer that coalesces many small Pandas DataFrames into
    larger Parquet files on S3 to reduce small-file problems.

    - Writes to Hive-style partitions: s3://{bucket}/{base_prefix}/{table}/dt={dt}/part-*.parquet
    - Target file size defaults to ~256MB
    - Uses zstd compression for smaller footprint (snappy is also fine if preferred)
    - Thread-safe per-table; suitable for concurrent producers
    """

    def __init__(
        self,
        bucket: str,
        base_prefix: str,
        dt: str,
        *,
        compression: str = "zstd",
        target_file_size_bytes: int = 256 * 1024 * 1024,
        min_rows_per_file: int = 50_000,
        schema_overrides: Optional[Dict[str, pa.Schema]] = None,
        s3_region: Optional[str] = None,
    ) -> None:
        self.bucket = bucket
        self.base_prefix = base_prefix.strip("/")
        self.dt = dt
        self.compression = compression
        self.target_file_size_bytes = target_file_size_bytes
        self.min_rows_per_file = min_rows_per_file
        self.schema_overrides = schema_overrides or {}

        self.fs = pafs.S3FileSystem(region=s3_region) if s3_region else pafs.S3FileSystem()

        # State per table
        self._buffers: Dict[str, List[pd.DataFrame]] = {}
        self._buffer_rows: Dict[str, int] = {}
        self._buffer_bytes: Dict[str, int] = {}
        self._locks: Dict[str, threading.Lock] = {}
        self._file_seq: Dict[str, int] = {}

        # Global lock for creating per-table entries
        self._global_lock = threading.Lock()

    def _ensure_table_state(self, table: str) -> None:
        if table not in self._locks:
            with self._global_lock:
                if table not in self._locks:
                    self._locks[table] = threading.Lock()
                    self._buffers[table] = []
                    self._buffer_rows[table] = 0
                    self._buffer_bytes[table] = 0
                    self._file_seq[table] = 0

    @staticmethod
    def _estimate_df_bytes(df: pd.DataFrame) -> int:
        try:
            return int(df.memory_usage(deep=True).sum())
        except Exception:
            # Fallback
            return max(8 * 1024, len(df) * max(1, len(df.columns)) * 8)

    def append(self, table: str, df: pd.DataFrame) -> None:
        """
        Append a DataFrame for a given logical table. Thread-safe.
        """
        if df is None or df.empty:
            return

        self._ensure_table_state(table)
        with self._locks[table]:
            # Normalize dtypes a bit to avoid type instability across batches
            # Avoid converting numeric columns to string — keep native types
            # Clean obviously problematic objects by casting to string
            for col, dtype in df.dtypes.items():
                if dtype == object:
                    # Keep as-is if already strings; this avoids Arrow type confusion
                    df[col] = df[col].astype("string")

            self._buffers[table].append(df)
            self._buffer_rows[table] += len(df)
            self._buffer_bytes[table] += self._estimate_df_bytes(df)

            should_flush = (
                self._buffer_rows[table] >= self.min_rows_per_file
                or self._buffer_bytes[table] >= self.target_file_size_bytes
            )

            if should_flush:
                self._flush_locked(table)

    def flush(self, table: str) -> None:
        self._ensure_table_state(table)
        with self._locks[table]:
            self._flush_locked(table)

    def _flush_locked(self, table: str) -> None:
        if not self._buffers[table]:
            return

        df = pd.concat(self._buffers[table], ignore_index=True)
        self._buffers[table] = []
        self._buffer_rows[table] = 0
        self._buffer_bytes[table] = 0

        # Convert to Arrow Table with optional schema override
        table_schema = self.schema_overrides.get(table)
        if table_schema is not None:
            arr_table = pa.Table.from_pandas(df, schema=table_schema, preserve_index=False)
        else:
            arr_table = pa.Table.from_pandas(df, preserve_index=False)

        # Construct S3 path
        seq = self._file_seq[table]
        self._file_seq[table] += 1
        file_uuid = uuid.uuid4().hex[:12]
        out_path = (
            f"{self.base_prefix}/{table}/dt={self.dt}/part-{table}-{self.dt}-{seq:05d}-{file_uuid}.parquet"
        )

        # Use Arrow filesystem to write directly to S3
        with self.fs.open_output_stream((self.bucket, out_path)) as out_stream:
            pq.write_table(
                arr_table,
                out_stream,
                compression=self.compression,
                use_dictionary=True,
                # Keep modest row group size to aid predicate pushdown without exploding file count
                # Values in rows; tune as needed for your average row size
                row_group_size=128_000,
            )

    def close(self) -> None:
        # Flush all tables
        # Copy keys to avoid mutation while iterating
        tables = list(self._buffers.keys())
        for t in tables:
            self.flush(t)


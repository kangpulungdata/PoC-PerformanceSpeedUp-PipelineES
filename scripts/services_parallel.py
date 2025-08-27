from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable, List, Optional

import logging
from elasticsearch import Elasticsearch

# Reuse existing project modules at runtime
import mapping as mappingTask  # type: ignore
from .inserting_fast import insert_all_table
from .writer_buffer import BufferedParquetS3Writer


logger = logging.getLogger("es_parallel")


def _scroll_slice_worker(
    es: Elasticsearch,
    index: str,
    doc_type: Optional[str],
    query_body: dict,
    size: int,
    slice_id: int,
    max_slices: int,
    writer: BufferedParquetS3Writer,
    before_batch: Optional[Callable[[int, int], None]] = None,
    after_batch: Optional[Callable[[int, int], None]] = None,
) -> int:
    """
    Executes a single sliced scroll and writes batches using the provided writer.
    Returns number of scroll batches processed.
    """
    body = {
        "slice": {"id": slice_id, "max": max_slices},
        **query_body,
    }

    kwargs = dict(index=index, scroll="10m", size=size, body=body)
    if doc_type:
        kwargs["doc_type"] = doc_type

    data = es.search(**kwargs)
    sid = data.get("_scroll_id")
    scroll_size = len(data["hits"]["hits"]) if "hits" in data else 0
    batches = 0

    while scroll_size > 0:
        if before_batch:
            before_batch(slice_id, batches)

        prepared = mappingTask.get_all_data(data["hits"]["hits"])  # type: ignore
        insert_all_table(prepared, writer)

        # next page
        data = es.scroll(scroll_id=sid, scroll="10m")
        sid = data.get("_scroll_id")
        scroll_size = len(data["hits"]["hits"]) if "hits" in data else 0
        batches += 1

        if after_batch:
            after_batch(slice_id, batches)

    return batches


def execute_task_parallel(
    *,
    host: str,
    index: str,
    doc_type: Optional[str] = None,
    size: int = 2000,
    slices: int = 8,
    timeout: int = 120,
    writer: BufferedParquetS3Writer,
) -> int:
    """
    Run sliced-scroll across `slices` workers and write to S3 via writer.
    Returns total number of batches.
    """
    es = Elasticsearch([{"host": host, "port": 80}], timeout=timeout)
    query_body = {"query": {"bool": {"must": {"match_all": {}}}}}

    total_batches = 0

    with ThreadPoolExecutor(max_workers=slices) as pool:
        futures = [
            pool.submit(
                _scroll_slice_worker,
                es,
                index,
                doc_type,
                query_body,
                size,
                slice_id,
                slices,
                writer,
                None,
                None,
            )
            for slice_id in range(slices)
        ]

        for fut in as_completed(futures):
            try:
                total_batches += fut.result()
            except Exception as exc:  # pragma: no cover
                logger.exception("Slice failed: %s", exc)
                raise

    return total_batches


"""
Spark Console Streaming Utilities
=================================

Provides reusable functionality for writing Spark Structured
Streaming results to the console.

Responsibilities:
    - Configure the console streaming sink.
    - Configure streaming output modes.
    - Configure processing triggers and checkpoint locations.
    - Control the number and formatting of displayed records.

Purpose:
    Development, diagnostics, and real-time analytics visualization.
"""

from typing import Literal

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

OutputMode = Literal["append", "update", "complete"]


def write_console_stream(
    df: DataFrame,
    checkpoint_path: str,
    query_name: str,
    output_mode: OutputMode = "update",
    trigger_seconds: int = 10,
    num_rows: int = 50,
    truncate: bool = False,
) -> StreamingQuery:

    return (
        df.writeStream.format("console")
        .outputMode(output_mode)
        .option("checkpointLocation", checkpoint_path)
        .option("numRows", num_rows)
        .option("truncate", str(truncate).lower())
        .queryName(query_name)
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )

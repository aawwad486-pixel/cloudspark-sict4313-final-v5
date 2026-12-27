"""Convert the raw dataset once to N Parquet files, the input of every timed run.

With scale S every row is written S times, so that the timed work is large compared
with task scheduling. The scale is printed and recorded with every run.
"""

import sys

from cloudspark.config import get_settings
from cloudspark.jobs import common
from cloudspark.spark_session import build_session

source, fmt, target = sys.argv[1:4]
parts, scale = int(sys.argv[4]), int(sys.argv[5])
spark = build_session("bench-make-input", get_settings())
frame = common.normalize_columns(common.read_dataset(spark, source, fmt))
if scale > 1:
    frame = frame.crossJoin(spark.range(scale).withColumnRenamed("id", "_copy")).drop("_copy")
frame.repartition(parts).write.mode("overwrite").parquet(target)
print("BENCH_ROWS", spark.read.parquet(target).count())
spark.stop()

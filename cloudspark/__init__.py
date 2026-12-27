"""Cloud-Based Parallel Data Processing Service.

A small web application that stores uploaded datasets, profiles and prepares them,
and runs Apache Spark analytics jobs. Storage (local folder or S3) and the Spark
master (local or cluster) come from the configuration; the defaults are local.
"""

__version__ = "1.0.0"

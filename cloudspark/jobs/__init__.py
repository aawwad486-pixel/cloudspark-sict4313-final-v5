"""Spark job implementations.

Every job module exposes ``run(ctx) -> dict`` and returns a result payload with
three sections: ``metrics`` (numbers shown in the UI and used in the report),
``preview`` (a small sample for display) and ``outputs`` (the object-storage
keys that were written).
"""

JOB_TYPES = {
    "profile": "Dataset profiling (metrics and summary)",
    "prep": "Data preparation (cleaning, features, summary)",
    "supervised": "Supervised learning - cancellation classification",
    "kmeans": "Unsupervised learning - K-Means customer segmentation",
    "fpgrowth": "Frequent itemsets - FP-Growth market basket analysis",
    "timeagg": "Time aggregation - revenue, orders and seasonality",
}

ANALYTICS_JOBS = ("supervised", "kmeans", "fpgrowth", "timeagg")

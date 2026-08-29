# Step 6 TDD evidence

Tests were authored before `analytics/transforms.py` and `analytics/job.py`.

## RED

The pinned Spark 3.5.3 image collected the static-DataFrame tests and failed on the
missing production module:

```text
analytics/tests/test_transforms.py:7: in <module>
    from analytics.transforms import event_type_counts, trending_repositories
E   ModuleNotFoundError: No module named 'analytics.transforms'
1 error in 0.46s
```

## GREEN

After the minimal transform implementation:

```text
..                                                                       [100%]
2 passed, 1 deselected in 20.70s
```

The real Kafka/Postgres bounded integration path then completed:

```text
.                                                                        [100%]
1 passed, 2 deselected in 50.65s
```

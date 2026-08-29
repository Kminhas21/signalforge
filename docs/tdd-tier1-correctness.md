# Tier-1 streaming-semantics repair TDD evidence

## RED

`test_stateful_windows_combine_events_across_available_now_microbatches` seeds a
bounded query, then restarts it from the same checkpoint with an additional
`IssuesEvent` in the original 12:00 window. Against the prior implementation the
second `foreachBatch` re-aggregated only its raw input and upserted `IssuesEvent` as
`1`, overwriting the first batch's value instead of producing the required `2`.

```text
E       AssertionError: assert ... 'IssuesEvent', 1 ... == ... 'IssuesEvent', 2 ...
```

## GREEN

After moving the metric aggregation ahead of the streaming sink and retaining one
watermark-bounded stateful query, the regression passes with the production Kafka,
checkpoint, and JDBC topology:

```text
.                                                                        [100%]
1 passed in 86.06s (0:01:26)
```

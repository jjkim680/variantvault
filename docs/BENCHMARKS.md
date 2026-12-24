| Metric (Query 2) | Before (nest loop join) | After (pre-aggregated CTEs) | Improvement |
| --- | ---: | ---: | ---: |
| Total execution time | `76.0 ms` | `~7 ms` | ~11× faster |
| Nested Loop Left Join | `68.6 ms` | `6.7 ms` | ~10× faster |
| Rows removed by `ILIKE` filter | `21,115` | `1,006` | ~21× fewer checks |
| Rows emitted by join | `1,836` | `41` | ~45× smaller |

Because of the joins between the fact table and dimension tables, the best place to add indexes are on the foreign keys of the fact table.
These attributes are `gold.fact_variant_annotations`'s gene_id and dimension_id.
After rebuilding dbt so dbt actually apply the post hooks from `dbt_project.yml`, I looked at query plan performance with `EXPLAIN ANALYZE`, and saw Postgres rightly keep `Seq Scan` because 152 rows is only 4 cached pages.
But I noticed that Query 2 took a long time compared to the other queries at `76.0 ms`. The step that took the most time was a nested loop that took `68.6ms`, which is about 90% of the Query 2 execution time. This is suboptimal because it discarded 21,115 rows, which meant that it was combining a bunch of rows just to drop it soon after.
So I rewrote Query 2 to pre-aggregate in two CTEs before joining, dropping runtime by ~11 times. 
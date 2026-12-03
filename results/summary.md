# Benchmark summary

## Single-node vs sharded (throughput in ops/s, latency in ms)

| config | op | thr single | thr sharded | speed-up | p95 single | p95 sharded | p99 single | p99 sharded |
|---|---|---|---|---|---|---|---|---|
| C1 (500k, 20 cl.) | Q1 | 10601.7 | 9128.8 | 0.86x | 3.4 | 4.2 | 4.6 | 5.7 |
| C1 (500k, 20 cl.) | Q2 | 161.8 | 1224.0 | 7.56x | 205.0 | 61.3 | 298.9 | 69.4 |
| C1 (500k, 20 cl.) | Q3 | 1366.0 | 659.9 | 0.48x | 84.3 | 86.7 | 92.5 | 90.3 |
| C1 (500k, 20 cl.) | W1 | 4738.6 | 6718.6 | 1.42x | 4.6 | 4.5 | 63.1 | 6.6 |
| C2 (500k, 80 cl.) | Q1 | 9764.5 | 7985.7 | 0.82x | 16.8 | 22.4 | 51.6 | 31.7 |
| C2 (500k, 80 cl.) | Q2 | 128.1 | 1137.7 | 8.88x | 1187.4 | 117.3 | 1410.8 | 184.4 |
| C2 (500k, 80 cl.) | Q3 | 954.9 | 577.0 | 0.60x | 187.1 | 203.7 | 207.4 | 290.0 |
| C2 (500k, 80 cl.) | W1 | 3281.1 | 7014.4 | 2.14x | 86.1 | 39.4 | 98.0 | 66.1 |
| C3 (2m, 20 cl.) | Q1 | 7984.6 | 8517.6 | 1.07x | 4.2 | 4.6 | 18.5 | 6.3 |
| C3 (2m, 20 cl.) | Q2 | 4.6 | 71.2 | 15.59x | 6678.6 | 491.1 | 8195.7 | 583.8 |
| C3 (2m, 20 cl.) | Q3 | 381.8 | 635.9 | 1.67x | 101.5 | 87.0 | 187.1 | 90.4 |
| C3 (2m, 20 cl.) | W1 | 4522.7 | 6973.7 | 1.54x | 5.4 | 4.3 | 65.0 | 6.4 |
| C4 (2m, 80 cl.) | Q1 | 6078.0 | 8183.1 | 1.35x | 50.0 | 21.5 | 78.4 | 30.0 |
| C4 (2m, 80 cl.) | Q2 | 3.8 | 75.1 | 19.91x | 26380.8 | 1909.2 | 29673.4 | 2504.9 |
| C4 (2m, 80 cl.) | Q3 | 411.9 | 602.6 | 1.46x | 491.8 | 197.8 | 709.4 | 217.9 |
| C4 (2m, 80 cl.) | W1 | 3109.2 | 7298.3 | 2.35x | 89.5 | 34.3 | 100.7 | 62.1 |

## explain('executionStats')

| arch    | scale   | query   | top_stage         |   n_shards_targeted | uses_ixscan   | uses_collscan   |   nReturned |   totalKeysExamined |   totalDocsExamined |   executionTimeMillis |
|:--------|:--------|:--------|:------------------|--------------------:|:--------------|:----------------|------------:|--------------------:|--------------------:|----------------------:|
| single  | 500k    | Q1      | PROJECTION_SIMPLE |                   1 | True          | False           |           5 |                   5 |                   5 |                     0 |
| single  | 500k    | Q2      | PROJECTION_SIMPLE |                   1 | True          | False           |         440 |                 443 |                 440 |                    12 |
| single  | 2m      | Q1      | PROJECTION_SIMPLE |                   1 | True          | False           |           1 |                   1 |                   1 |                     0 |
| single  | 2m      | Q2      | PROJECTION_SIMPLE |                   1 | True          | False           |        2143 |                2146 |                2143 |                   137 |
| sharded | 2m      | Q1      | SINGLE_SHARD      |                   1 | True          | False           |           1 |                   1 |                   1 |                     0 |
| sharded | 2m      | Q2      | SHARD_MERGE       |                   3 | True          | False           |        2143 |                2152 |                2143 |                    27 |
| sharded | 500k    | Q1      | SINGLE_SHARD      |                   1 | True          | False           |           5 |                   5 |                   5 |                     0 |
| sharded | 500k    | Q2      | SHARD_MERGE       |                   3 | True          | False           |         440 |                 449 |                 440 |                     5 |

## Bulk load (Spark -> MongoDB)

| arch    | scale   | collection   |    docs |   seconds |   docs_per_s |
|:--------|:--------|:-------------|--------:|----------:|-------------:|
| single  | 500k    | products     |  204426 |     6.281 |      32545.5 |
| single  | 500k    | reviews      |  500000 |    23.894 |      20925.7 |
| single  | 2m      | products     |  517412 |    18.167 |      28481.2 |
| single  | 2m      | reviews      | 2000000 |   318.556 |       6278.3 |
| sharded | 2m      | products     |  517412 |    16.294 |      31754.1 |
| sharded | 2m      | reviews      | 2000000 |    36.355 |      55012.6 |
| sharded | 500k    | products     |  204426 |     6.047 |      33805   |
| sharded | 500k    | reviews      |  500000 |     5.303 |      94289.4 |

## Q3-full vs Spark (median seconds)

| arch    | scale   | engine             |   median_s |   runs | status   |
|:--------|:--------|:-------------------|-----------:|-------:|:---------|
| sharded | 2m      | mongo_group_lookup |     29.251 |      3 | ok       |
| sharded | 2m      | mongo_lookup_join  |     89.165 |      3 | ok       |
| sharded | 2m      | spark              |     10.004 |      3 | ok       |
| sharded | 500k    | mongo_group_lookup |      5.677 |      3 | ok       |
| sharded | 500k    | mongo_lookup_join  |     22.226 |      3 | ok       |
| sharded | 500k    | spark              |      2.797 |      3 | ok       |
| single  | 2m      | mongo_group_lookup |     27.955 |      3 | ok       |
| single  | 2m      | mongo_lookup_join  |    118.575 |      3 | ok       |
| single  | 2m      | spark              |     14.198 |      3 | ok       |
| single  | 500k    | mongo_group_lookup |      5.049 |      3 | ok       |
| single  | 500k    | mongo_lookup_join  |     10.506 |      3 | ok       |
| single  | 500k    | spark              |      3.659 |      3 | ok       |


## Analytics correctness (Spark vs native pipelines)

| run | pipeline | per-category stats | top-10 |
|---|---|---|---|
| sharded_2m | mongo_group_lookup | OK | OK |
| sharded_2m | mongo_lookup_join | OK | OK |
| sharded_500k | mongo_group_lookup | OK | OK |
| sharded_500k | mongo_lookup_join | OK | OK |
| single_2m | mongo_group_lookup | OK | OK |
| single_2m | mongo_lookup_join | OK | OK |
| single_500k | mongo_group_lookup | OK | OK |
| single_500k | mongo_lookup_join | OK | OK |

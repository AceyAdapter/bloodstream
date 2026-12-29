# Verified replay of captured Bluesky commits

180 trials; 19,358,784 checked deliveries. Medians of three rotations per server.

[Method and reproduction](TRAFFIC.md) · [Runner](../server/real-suite.mjs) · [Validation](../server/real-report.mjs) · [12-rotation repeat](REPLICATION.md)

Cold caches, local relay and PLC fixtures, Bloodstream lookup limit 64. Click a sample for all nine trials. Burst latency includes time in the queue. At 300 commits/s, throughput is capped by the sender. Small differences can fall within run-to-run noise.

## Deliveries/s — Bloodstream led 18/20

| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| [primary](traffic-primary-64-10-paced.json) | 64 | 300/s | 10 ms | 18,915 | 18,954 | 12,127 |
| [primary](traffic-primary-1000-10-paced.json) | 1000 | 300/s | 10 ms | 289,778 | 271,384 | 144,251 |
| [primary](traffic-primary-64-0.json) | 64 | burst | 0 ms | 157,675 | 64,479 | 29,374 |
| [primary](traffic-primary-1000-0.json) | 1000 | burst | 0 ms | 781,361 | 328,689 | 168,533 |
| [primary](traffic-primary-1-10.json) | 1 | burst | 10 ms | 2,686 | 2,478 | 424 |
| [primary](traffic-primary-8-10.json) | 8 | burst | 10 ms | 20,412 | 19,325 | 3,416 |
| [primary](traffic-primary-16-10.json) | 16 | burst | 10 ms | 40,965 | 37,529 | 6,768 |
| [primary](traffic-primary-64-10.json) | 64 | burst | 10 ms | 154,829 | 128,362 | 26,566 |
| [primary](traffic-primary-128-10.json) | 128 | burst | 10 ms | 192,757 | 196,321 | 51,659 |
| [primary](traffic-primary-256-10.json) | 256 | burst | 10 ms | 350,250 | 260,569 | 86,246 |
| [primary](traffic-primary-512-10.json) | 512 | burst | 10 ms | 559,817 | 299,506 | 132,961 |
| [primary](traffic-primary-1000-10.json) | 1000 | burst | 10 ms | 768,245 | 318,702 | 175,355 |
| [primary](traffic-primary-64-50.json) | 64 | burst | 50 ms | 62,022 | 36,973 | 17,512 |
| [primary](traffic-primary-1000-50.json) | 1000 | burst | 50 ms | 688,715 | 249,896 | 146,326 |
| [primary](traffic-primary-64-10-filter.json) | 64 | filtered | 10 ms | 152,692 | 121,601 | 26,626 |
| [primary](traffic-primary-1000-10-filter.json) | 1000 | filtered | 10 ms | 771,589 | 312,488 | 164,578 |
| [holdout](traffic-holdout-64-0.json) | 64 | burst | 0 ms | 193,976 | 171,875 | 30,080 |
| [holdout](traffic-holdout-1000-0.json) | 1000 | burst | 0 ms | 809,101 | 328,829 | 171,973 |
| [holdout](traffic-holdout-64-10.json) | 64 | burst | 10 ms | 154,374 | 125,042 | 26,905 |
| [holdout](traffic-holdout-1000-10.json) | 1000 | burst | 10 ms | 771,869 | 304,269 | 156,882 |

## CPU seconds — Bloodstream led 20/20

| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| [primary](traffic-primary-64-10-paced.json) | 64 | 300/s | 10 ms | 0.31 | 0.48 | 0.35 |
| [primary](traffic-primary-1000-10-paced.json) | 1000 | 300/s | 10 ms | 0.78 | 3.24 | 4.09 |
| [primary](traffic-primary-64-0.json) | 64 | burst | 0 ms | 0.04 | 0.19 | 0.18 |
| [primary](traffic-primary-1000-0.json) | 1000 | burst | 0 ms | 0.14 | 2.95 | 3.75 |
| [primary](traffic-primary-1-10.json) | 1 | burst | 10 ms | 0.03 | 0.10 | 0.10 |
| [primary](traffic-primary-8-10.json) | 8 | burst | 10 ms | 0.04 | 0.13 | 0.12 |
| [primary](traffic-primary-16-10.json) | 16 | burst | 10 ms | 0.04 | 0.14 | 0.14 |
| [primary](traffic-primary-64-10.json) | 64 | burst | 10 ms | 0.05 | 0.26 | 0.26 |
| [primary](traffic-primary-128-10.json) | 128 | burst | 10 ms | 0.06 | 0.44 | 0.43 |
| [primary](traffic-primary-256-10.json) | 256 | burst | 10 ms | 0.08 | 0.79 | 0.92 |
| [primary](traffic-primary-512-10.json) | 512 | burst | 10 ms | 0.10 | 1.54 | 1.79 |
| [primary](traffic-primary-1000-10.json) | 1000 | burst | 10 ms | 0.13 | 2.92 | 3.86 |
| [primary](traffic-primary-64-50.json) | 64 | burst | 50 ms | 0.06 | 0.28 | 0.31 |
| [primary](traffic-primary-1000-50.json) | 1000 | burst | 50 ms | 0.20 | 2.98 | 3.92 |
| [primary](traffic-primary-64-10-filter.json) | 64 | filtered | 10 ms | 0.05 | 0.27 | 0.28 |
| [primary](traffic-primary-1000-10-filter.json) | 1000 | filtered | 10 ms | 0.13 | 3.00 | 3.91 |
| [holdout](traffic-holdout-64-0.json) | 64 | burst | 0 ms | 0.05 | 0.19 | 0.17 |
| [holdout](traffic-holdout-1000-0.json) | 1000 | burst | 0 ms | 0.14 | 2.95 | 3.82 |
| [holdout](traffic-holdout-64-10.json) | 64 | burst | 10 ms | 0.05 | 0.26 | 0.26 |
| [holdout](traffic-holdout-1000-10.json) | 1000 | burst | 10 ms | 0.15 | 3.02 | 3.90 |

## Peak RSS (MiB) — Bloodstream led 20/20

| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| [primary](traffic-primary-64-10-paced.json) | 64 | 300/s | 10 ms | 12.8 | 58.7 | 91.4 |
| [primary](traffic-primary-1000-10-paced.json) | 1000 | 300/s | 10 ms | 16.8 | 123.7 | 852.9 |
| [primary](traffic-primary-64-0.json) | 64 | burst | 0 ms | 15.1 | 62.8 | 100.8 |
| [primary](traffic-primary-1000-0.json) | 1000 | burst | 0 ms | 20.2 | 129.9 | 863.7 |
| [primary](traffic-primary-1-10.json) | 1 | burst | 10 ms | 14.4 | 53.6 | 47.0 |
| [primary](traffic-primary-8-10.json) | 8 | burst | 10 ms | 14.6 | 54.0 | 53.2 |
| [primary](traffic-primary-16-10.json) | 16 | burst | 10 ms | 14.5 | 56.5 | 60.0 |
| [primary](traffic-primary-64-10.json) | 64 | burst | 10 ms | 14.2 | 60.9 | 99.8 |
| [primary](traffic-primary-128-10.json) | 128 | burst | 10 ms | 15.0 | 65.5 | 154.0 |
| [primary](traffic-primary-256-10.json) | 256 | burst | 10 ms | 15.4 | 76.5 | 259.6 |
| [primary](traffic-primary-512-10.json) | 512 | burst | 10 ms | 16.6 | 93.0 | 468.9 |
| [primary](traffic-primary-1000-10.json) | 1000 | burst | 10 ms | 18.8 | 126.8 | 862.7 |
| [primary](traffic-primary-64-50.json) | 64 | burst | 50 ms | 14.4 | 60.1 | 99.8 |
| [primary](traffic-primary-1000-50.json) | 1000 | burst | 50 ms | 18.7 | 127.9 | 861.4 |
| [primary](traffic-primary-64-10-filter.json) | 64 | filtered | 10 ms | 14.4 | 60.6 | 99.9 |
| [primary](traffic-primary-1000-10-filter.json) | 1000 | filtered | 10 ms | 18.7 | 128.9 | 866.1 |
| [holdout](traffic-holdout-64-0.json) | 64 | burst | 0 ms | 14.5 | 65.1 | 101.6 |
| [holdout](traffic-holdout-1000-0.json) | 1000 | burst | 0 ms | 19.7 | 127.5 | 863.3 |
| [holdout](traffic-holdout-64-10.json) | 64 | burst | 10 ms | 14.5 | 60.6 | 99.9 |
| [holdout](traffic-holdout-1000-10.json) | 1000 | burst | 10 ms | 19.0 | 125.1 | 865.9 |

## p99 latency (ms) — Bloodstream led 19/20

| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| [primary](traffic-primary-64-10-paced.json) | 64 | 300/s | 10 ms | 19.4 | 25.1 | 509.3 |
| [primary](traffic-primary-1000-10-paced.json) | 1000 | 300/s | 10 ms | 44.3 | 150.4 | 915.6 |
| [primary](traffic-primary-64-0.json) | 64 | burst | 0 ms | 101.1 | 103.9 | 554.9 |
| [primary](traffic-primary-1000-0.json) | 1000 | burst | 0 ms | 319.0 | 769.1 | 1501.7 |
| [primary](traffic-primary-1-10.json) | 1 | burst | 10 ms | 93.1 | 101.2 | 602.0 |
| [primary](traffic-primary-8-10.json) | 8 | burst | 10 ms | 98.7 | 103.8 | 597.2 |
| [primary](traffic-primary-16-10.json) | 16 | burst | 10 ms | 98.2 | 107.2 | 602.4 |
| [primary](traffic-primary-64-10.json) | 64 | burst | 10 ms | 103.7 | 125.4 | 613.4 |
| [primary](traffic-primary-128-10.json) | 128 | burst | 10 ms | 167.0 | 163.4 | 630.0 |
| [primary](traffic-primary-256-10.json) | 256 | burst | 10 ms | 183.2 | 247.0 | 754.1 |
| [primary](traffic-primary-512-10.json) | 512 | burst | 10 ms | 228.3 | 432.1 | 974.3 |
| [primary](traffic-primary-1000-10.json) | 1000 | burst | 10 ms | 322.5 | 793.4 | 1440.7 |
| [primary](traffic-primary-64-50.json) | 64 | burst | 50 ms | 262.2 | 438.6 | 932.9 |
| [primary](traffic-primary-1000-50.json) | 1000 | burst | 50 ms | 361.9 | 1012.9 | 1729.6 |
| [primary](traffic-primary-64-10-filter.json) | 64 | filtered | 10 ms | 105.4 | 132.6 | 612.0 |
| [primary](traffic-primary-1000-10-filter.json) | 1000 | filtered | 10 ms | 323.4 | 811.0 | 1535.3 |
| [holdout](traffic-holdout-64-0.json) | 64 | burst | 0 ms | 83.8 | 95.2 | 549.3 |
| [holdout](traffic-holdout-1000-0.json) | 1000 | burst | 0 ms | 313.3 | 781.8 | 1494.2 |
| [holdout](traffic-holdout-64-10.json) | 64 | burst | 10 ms | 106.1 | 131.1 | 615.8 |
| [holdout](traffic-holdout-1000-10.json) | 1000 | burst | 10 ms | 329.3 | 844.8 | 1636.1 |

## Time to first delivery and gaps between deliveries

Milliseconds, in the order **Bloodstream / Go / Zig**. First measures time from the initial relay send until any reader receives an event. All started ends when every reader has received at least one event. Longest gap is the maximum time between consecutive receipts on any one connection, excluding startup. Each cell shows the median across three trials per server. The subscriber process and its other sockets contribute to these times.

| Sample | Clients | Workload | Added PLC delay | First | All started | Longest gap |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| [primary](traffic-primary-64-10-paced.json) | 64 | 300/s | 10 ms | 17.3 / 22.4 / 185.2 | 19.2 / 25.1 / 199.4 | 8.2 / 17.5 / 502.7 |
| [primary](traffic-primary-1000-10-paced.json) | 1000 | 300/s | 10 ms | 21.1 / 23.2 / 189.9 | 34.5 / 38.2 / 221.0 | 23.4 / 125.8 / 512.3 |
| [primary](traffic-primary-64-0.json) | 64 | burst | 0 ms | 31.3 / 14.8 / 17.7 | 33.4 / 54.1 / 24.8 | 53.3 / 194.5 / 499.0 |
| [primary](traffic-primary-1000-0.json) | 1000 | burst | 0 ms | 38.0 / 24.6 / 27.5 | 49.8 / 261.5 / 172.7 | 256.3 / 273.6 / 537.3 |
| [primary](traffic-primary-1-10.json) | 1 | burst | 10 ms | 25.6 / 26.1 / 38.9 | 25.6 / 26.1 / 38.9 | 10.6 / 10.7 / 500.0 |
| [primary](traffic-primary-8-10.json) | 8 | burst | 10 ms | 23.9 / 27.7 / 38.5 | 24.6 / 29.9 / 40.0 | 13.3 / 12.5 / 500.9 |
| [primary](traffic-primary-16-10.json) | 16 | burst | 10 ms | 24.6 / 25.8 / 37.5 | 25.7 / 29.8 / 42.0 | 12.9 / 14.8 / 500.2 |
| [primary](traffic-primary-64-10.json) | 64 | burst | 10 ms | 25.9 / 26.7 / 43.4 | 27.8 / 40.0 / 54.3 | 16.0 / 23.0 / 500.8 |
| [primary](traffic-primary-128-10.json) | 128 | burst | 10 ms | 34.5 / 26.8 / 41.1 | 37.3 / 52.3 / 61.5 | 101.7 / 49.0 / 500.5 |
| [primary](traffic-primary-256-10.json) | 256 | burst | 10 ms | 35.2 / 26.7 / 41.7 | 39.4 / 60.2 / 49.4 | 122.4 / 51.6 / 507.3 |
| [primary](traffic-primary-512-10.json) | 512 | burst | 10 ms | 35.7 / 27.3 / 43.3 | 42.1 / 93.6 / 122.0 | 161.1 / 91.7 / 509.6 |
| [primary](traffic-primary-1000-10.json) | 1000 | burst | 10 ms | 31.7 / 26.4 / 60.8 | 47.9 / 143.2 / 207.7 | 241.2 / 221.2 / 536.0 |
| [primary](traffic-primary-64-50.json) | 64 | burst | 50 ms | 65.5 / 106.6 / 124.9 | 67.5 / 119.3 / 130.4 | 51.8 / 61.3 / 501.7 |
| [primary](traffic-primary-1000-50.json) | 1000 | burst | 50 ms | 65.1 / 120.7 / 140.0 | 77.2 / 227.4 / 190.3 | 199.3 / 207.2 / 542.7 |
| [primary](traffic-primary-64-10-filter.json) | 64 | filtered | 10 ms | 24.8 / 25.6 / 43.0 | 27.3 / 37.7 / 59.7 | 18.2 / 22.4 / 499.5 |
| [primary](traffic-primary-1000-10-filter.json) | 1000 | filtered | 10 ms | 35.8 / 34.9 / 54.6 | 48.6 / 156.6 / 106.0 | 250.3 / 188.0 / 545.6 |
| [holdout](traffic-holdout-64-0.json) | 64 | burst | 0 ms | 6.7 / 14.9 / 16.4 | 8.8 / 80.6 / 47.1 | 55.0 / 57.4 / 500.9 |
| [holdout](traffic-holdout-1000-0.json) | 1000 | burst | 0 ms | 24.6 / 27.2 / 22.6 | 37.0 / 271.2 / 109.7 | 265.1 / 272.6 / 539.9 |
| [holdout](traffic-holdout-64-10.json) | 64 | burst | 10 ms | 26.7 / 25.3 / 44.1 | 28.9 / 39.7 / 51.4 | 19.8 / 24.1 / 501.6 |
| [holdout](traffic-holdout-1000-10.json) | 1000 | burst | 10 ms | 36.1 / 28.5 / 60.6 | 49.9 / 118.3 / 155.6 | 249.8 / 227.8 / 559.3 |

# Verified replay of captured Bluesky commits — repeat study

720 trials; 77,435,136 checked deliveries. Medians of 12 rotations per server.

[Method and reproduction](TRAFFIC.md) · [Runner](../server/real-suite.mjs) · [Validation](../server/real-report.mjs)

Cold caches, local relay and PLC fixtures, Bloodstream lookup limit 64. The [raw archive](replication.json) includes all 36 runs per condition. Burst latency includes time in the queue. At 300 commits/s, throughput is capped by the sender. Small differences can fall within run-to-run noise.

## Variation between rotations

Each rotation runs Bloodstream, Go and Zig once. Counts below show how often Bloodstream strictly led both peers in the same rotation, out of 12. Ties do not count. The tables below this one compare medians, averaging the two middle values for each metric. CPU time is sampled at 100 Hz. The [original three-rotation suite](RESULTS.md) is separate.

Bloodstream led on all four metrics together in 226 of 240 rotations, including 84 of 84 at 1,000 subscribers.

| Sample | Clients | Workload | Added PLC delay | Deliveries/s | CPU | RSS | p99 | All four |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| primary | 64 | 300/s | 10 ms | 11 | 12 | 12 | 12 | 11 |
| primary | 1000 | 300/s | 10 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 64 | burst | 0 ms | 8 | 12 | 12 | 8 | 8 |
| primary | 1000 | burst | 0 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 1 | burst | 10 ms | 10 | 12 | 12 | 10 | 10 |
| primary | 8 | burst | 10 ms | 11 | 12 | 12 | 11 | 11 |
| primary | 16 | burst | 10 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 64 | burst | 10 ms | 11 | 12 | 12 | 11 | 11 |
| primary | 128 | burst | 10 ms | 11 | 12 | 12 | 11 | 11 |
| primary | 256 | burst | 10 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 512 | burst | 10 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 1000 | burst | 10 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 64 | burst | 50 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 1000 | burst | 50 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 64 | filtered | 10 ms | 12 | 12 | 12 | 12 | 12 |
| primary | 1000 | filtered | 10 ms | 12 | 12 | 12 | 12 | 12 |
| holdout | 64 | burst | 0 ms | 8 | 12 | 12 | 8 | 8 |
| holdout | 1000 | burst | 0 ms | 12 | 12 | 12 | 12 | 12 |
| holdout | 64 | burst | 10 ms | 12 | 12 | 12 | 12 | 12 |
| holdout | 1000 | burst | 10 ms | 12 | 12 | 12 | 12 | 12 |

## Deliveries/s — Bloodstream led 20/20

| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| primary | 64 | 300/s | 10 ms | 18,936.5 | 18,847 | 12,094.5 |
| primary | 1000 | 300/s | 10 ms | 291,525 | 271,739.5 | 149,845.5 |
| primary | 64 | burst | 0 ms | 198,354 | 182,102.5 | 29,459.5 |
| primary | 1000 | burst | 0 ms | 832,449 | 330,655 | 179,447 |
| primary | 1 | burst | 10 ms | 2,757 | 2,480 | 426 |
| primary | 8 | burst | 10 ms | 22,240.5 | 19,324.5 | 3,407 |
| primary | 16 | burst | 10 ms | 42,586.5 | 37,647.5 | 6,786.5 |
| primary | 64 | burst | 10 ms | 155,616 | 125,173.5 | 26,503 |
| primary | 128 | burst | 10 ms | 205,328.5 | 188,643 | 52,085.5 |
| primary | 256 | burst | 10 ms | 377,556.5 | 260,634 | 84,390.5 |
| primary | 512 | burst | 10 ms | 593,150.5 | 300,005 | 129,250 |
| primary | 1000 | burst | 10 ms | 761,243.5 | 307,363 | 162,559.5 |
| primary | 64 | burst | 50 ms | 62,655 | 37,030.5 | 17,449.5 |
| primary | 1000 | burst | 50 ms | 706,803.5 | 267,565 | 152,252 |
| primary | 64 | filtered | 10 ms | 160,491.5 | 127,193.5 | 26,576.5 |
| primary | 1000 | filtered | 10 ms | 766,935 | 311,342 | 165,727 |
| holdout | 64 | burst | 0 ms | 202,799.5 | 182,164.5 | 29,946 |
| holdout | 1000 | burst | 0 ms | 813,631 | 328,318.5 | 165,190.5 |
| holdout | 64 | burst | 10 ms | 162,350 | 126,290 | 27,094 |
| holdout | 1000 | burst | 10 ms | 800,152.5 | 320,905 | 164,269.5 |

## CPU seconds — Bloodstream led 20/20

| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| primary | 64 | 300/s | 10 ms | 0.300 | 0.475 | 0.375 |
| primary | 1000 | 300/s | 10 ms | 0.775 | 3.150 | 3.975 |
| primary | 64 | burst | 0 ms | 0.040 | 0.160 | 0.175 |
| primary | 1000 | burst | 0 ms | 0.140 | 2.965 | 3.930 |
| primary | 1 | burst | 10 ms | 0.030 | 0.100 | 0.095 |
| primary | 8 | burst | 10 ms | 0.030 | 0.120 | 0.110 |
| primary | 16 | burst | 10 ms | 0.030 | 0.140 | 0.140 |
| primary | 64 | burst | 10 ms | 0.050 | 0.270 | 0.270 |
| primary | 128 | burst | 10 ms | 0.065 | 0.430 | 0.360 |
| primary | 256 | burst | 10 ms | 0.075 | 0.765 | 0.950 |
| primary | 512 | burst | 10 ms | 0.090 | 1.525 | 1.905 |
| primary | 1000 | burst | 10 ms | 0.130 | 3.065 | 3.930 |
| primary | 64 | burst | 50 ms | 0.050 | 0.280 | 0.295 |
| primary | 1000 | burst | 50 ms | 0.190 | 2.995 | 3.910 |
| primary | 64 | filtered | 10 ms | 0.050 | 0.260 | 0.270 |
| primary | 1000 | filtered | 10 ms | 0.125 | 3.010 | 3.850 |
| holdout | 64 | burst | 0 ms | 0.040 | 0.160 | 0.185 |
| holdout | 1000 | burst | 0 ms | 0.150 | 2.985 | 3.975 |
| holdout | 64 | burst | 10 ms | 0.055 | 0.260 | 0.260 |
| holdout | 1000 | burst | 10 ms | 0.140 | 3.010 | 3.950 |

## Peak RSS (MiB) — Bloodstream led 20/20

| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| primary | 64 | 300/s | 10 ms | 12.6 | 58.8 | 91.1 |
| primary | 1000 | 300/s | 10 ms | 16.8 | 124.6 | 855.4 |
| primary | 64 | burst | 0 ms | 15.3 | 63.9 | 101.1 |
| primary | 1000 | burst | 0 ms | 20.5 | 127.6 | 863.3 |
| primary | 1 | burst | 10 ms | 14.5 | 53.5 | 47.0 |
| primary | 8 | burst | 10 ms | 14.7 | 54.6 | 53.1 |
| primary | 16 | burst | 10 ms | 14.9 | 56.1 | 59.8 |
| primary | 64 | burst | 10 ms | 15.1 | 61.1 | 99.7 |
| primary | 128 | burst | 10 ms | 15.3 | 64.6 | 154.9 |
| primary | 256 | burst | 10 ms | 15.7 | 77.2 | 260.2 |
| primary | 512 | burst | 10 ms | 16.6 | 93.8 | 467.5 |
| primary | 1000 | burst | 10 ms | 18.7 | 128.1 | 863.5 |
| primary | 64 | burst | 50 ms | 14.8 | 60.8 | 99.8 |
| primary | 1000 | burst | 50 ms | 18.7 | 128.5 | 863.3 |
| primary | 64 | filtered | 10 ms | 14.8 | 61.0 | 99.9 |
| primary | 1000 | filtered | 10 ms | 18.9 | 127.2 | 862.5 |
| holdout | 64 | burst | 0 ms | 15.5 | 63.8 | 101.2 |
| holdout | 1000 | burst | 0 ms | 19.7 | 128.5 | 862.1 |
| holdout | 64 | burst | 10 ms | 14.8 | 61.4 | 100.0 |
| holdout | 1000 | burst | 10 ms | 19.1 | 127.6 | 863.5 |

## p99 latency (ms) — Bloodstream led 20/20

| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| primary | 64 | 300/s | 10 ms | 18.7 | 25.2 | 513.7 |
| primary | 1000 | 300/s | 10 ms | 44.6 | 145.3 | 848.9 |
| primary | 64 | burst | 0 ms | 80.6 | 86.7 | 552.9 |
| primary | 1000 | burst | 0 ms | 301.3 | 765.1 | 1404.3 |
| primary | 1 | burst | 10 ms | 91.2 | 101.5 | 598.4 |
| primary | 8 | burst | 10 ms | 90.1 | 104.0 | 598.8 |
| primary | 16 | burst | 10 ms | 94.4 | 106.9 | 600.7 |
| primary | 64 | burst | 10 ms | 103.3 | 128.5 | 614.5 |
| primary | 128 | burst | 10 ms | 157.0 | 170.0 | 624.9 |
| primary | 256 | burst | 10 ms | 169.9 | 247.4 | 770.5 |
| primary | 512 | burst | 10 ms | 215.7 | 431.1 | 1003.8 |
| primary | 1000 | burst | 10 ms | 327.1 | 824.0 | 1554.1 |
| primary | 64 | burst | 50 ms | 259.7 | 440.0 | 935.8 |
| primary | 1000 | burst | 50 ms | 353.3 | 948.0 | 1661.1 |
| primary | 64 | filtered | 10 ms | 100.3 | 126.3 | 613.3 |
| primary | 1000 | filtered | 10 ms | 323.4 | 813.3 | 1522.5 |
| holdout | 64 | burst | 0 ms | 80.6 | 88.2 | 552.5 |
| holdout | 1000 | burst | 0 ms | 312.3 | 782.0 | 1554.2 |
| holdout | 64 | burst | 10 ms | 100.6 | 128.9 | 610.0 |
| holdout | 1000 | burst | 10 ms | 317.1 | 801.9 | 1562.0 |

## Time to first delivery and gaps between deliveries

Milliseconds, in the order **Bloodstream / Go / Zig**. First measures time from the initial relay send until any reader receives an event. All started ends when every reader has received at least one event. Longest gap is the maximum time between consecutive receipts on any one connection, excluding startup. Each cell shows the median across 12 trials per server. The subscriber process and its other sockets contribute to these times.

| Sample | Clients | Workload | Added PLC delay | First | All started | Longest gap |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| primary | 64 | 300/s | 10 ms | 17.4 / 22.5 / 188.6 | 19.3 / 25.3 / 196.7 | 7.3 / 17.3 / 503.5 |
| primary | 1000 | 300/s | 10 ms | 23.7 / 22.6 / 190.5 | 36.2 / 39.3 / 242.4 | 23.6 / 144.4 / 543.3 |
| primary | 64 | burst | 0 ms | 6.8 / 14.3 / 16.8 | 8.9 / 60.5 / 34.5 | 54.1 / 63.8 / 500.4 |
| primary | 1000 | burst | 0 ms | 13.6 / 26.0 / 26.2 | 26.7 / 287.3 / 104.8 | 255.3 / 271.7 / 537.6 |
| primary | 1 | burst | 10 ms | 23.7 / 25.9 / 38.2 | 23.7 / 25.9 / 38.2 | 9.9 / 10.9 / 499.9 |
| primary | 8 | burst | 10 ms | 23.6 / 25.6 / 37.2 | 24.1 / 27.8 / 38.7 | 10.8 / 12.9 / 500.6 |
| primary | 16 | burst | 10 ms | 27.8 / 25.5 / 38.3 | 28.5 / 29.8 / 40.2 | 11.5 / 14.9 / 500.8 |
| primary | 64 | burst | 10 ms | 26.7 / 25.3 / 43.0 | 28.7 / 39.7 / 53.9 | 16.8 / 23.5 / 501.2 |
| primary | 128 | burst | 10 ms | 30.3 / 25.4 / 42.8 | 33.2 / 49.2 / 55.3 | 100.2 / 48.3 / 502.3 |
| primary | 256 | burst | 10 ms | 32.4 / 25.4 / 43.2 | 36.3 / 57.3 / 67.9 | 106.7 / 51.0 / 508.8 |
| primary | 512 | burst | 10 ms | 33.5 / 24.9 / 44.6 | 39.4 / 82.7 / 103.1 | 154.7 / 96.5 / 516.6 |
| primary | 1000 | burst | 10 ms | 30.8 / 27.3 / 56.8 | 50.6 / 135.7 / 159.8 | 259.8 / 215.4 / 541.9 |
| primary | 64 | burst | 50 ms | 63.7 / 105.9 / 124.8 | 65.8 / 118.3 / 136.3 | 51.8 / 61.2 / 501.8 |
| primary | 1000 | burst | 50 ms | 65.4 / 68.8 / 136.6 | 78.2 / 148.2 / 239.8 | 190.5 / 195.0 / 536.2 |
| primary | 64 | filtered | 10 ms | 22.3 / 25.7 / 43.2 | 24.3 / 37.8 / 54.2 | 16.8 / 23.5 / 501.2 |
| primary | 1000 | filtered | 10 ms | 28.9 / 25.6 / 59.3 | 42.4 / 110.5 / 156.2 | 256.7 / 227.0 / 538.4 |
| holdout | 64 | burst | 0 ms | 7.2 / 13.9 / 17.9 | 9.3 / 68.8 / 40.0 | 46.5 / 63.0 / 501.8 |
| holdout | 1000 | burst | 0 ms | 13.6 / 27.3 / 25.4 | 26.3 / 248.5 / 74.2 | 267.4 / 286.9 / 542.3 |
| holdout | 64 | burst | 10 ms | 24.5 / 25.6 / 44.1 | 26.6 / 40.5 / 55.0 | 17.4 / 24.3 / 500.8 |
| holdout | 1000 | burst | 10 ms | 30.6 / 27.3 / 55.5 | 46.7 / 125.9 / 147.6 | 251.3 / 221.8 / 539.6 |

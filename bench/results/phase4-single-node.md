# Phase 4 Single-Node Benchmark Results

- **Host:** Darwin arm64 (Apple M2)
- **Go:** go version go1.26.1 darwin/arm64
- **Binary size (`bin/brook`):** 13M
- **Startup time (to `/healthz`):** 696.3 ms
- **Idle RSS:** 14.33 MiB
- **Sync mode:** `os`

| Workload | Partitions | Msg Size | Batch | Acks | Workers | Throughput (msgs/s) | Throughput (MB/s) | p50 (ms) | p99 (ms) | p99.9 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| produce-100B-1p-acks1 | 1 | 100 B | 100 | 1 | 1 | 1,607,995 | 153.35 | 0.053 | 0.144 | 0.348 |
| produce-100B-1p-acks0 | 1 | 100 B | 100 | 0 | 1 | 2,223,880 | 212.09 | 0.043 | 0.101 | 0.229 |
| produce-1KB-1p-acks1 | 1 | 1024 B | 100 | 1 | 1 | 844,290 | 824.50 | 0.089 | 0.390 | 2.285 |
| produce-1KB-4p-acks1 | 4 | 1024 B | 100 | 1 | 4 | 1,156,382 | 1129.28 | 0.273 | 3.548 | 4.765 |
| consume-1KB-4p | 4 | 1024 B | 100 | 1 | 4 | 2,309,652 | 2255.52 | 1.644 | 2.812 | 3.013 |
| mixed-1KB-4p-acks1 | 4 | 1024 B | 100 | 1 | 4 | 1,151,237 | 1124.26 | 0.512 | 6.984 | 10.279 |

- **Under-load RSS:** 21.58 MiB

## pprof Top CPU (during mixed workload)
```
File: brook
Type: cpu
Time: 2026-12-16 17:46:43 +0530
Duration: 3.03s, Total samples = 360ms (11.89%)
Showing nodes accounting for 360ms, 100% of 360ms total
Showing top 15 nodes out of 112
      flat  flat%   sum%        cum   cum%
     170ms 47.22% 47.22%      170ms 47.22%  syscall.rawsyscalln
      30ms  8.33% 55.56%       30ms  8.33%  runtime.kevent
      30ms  8.33% 63.89%       30ms  8.33%  runtime.pthread_cond_signal
      30ms  8.33% 72.22%       30ms  8.33%  runtime.pthread_cond_wait
      20ms  5.56% 77.78%       20ms  5.56%  hash/crc32.castagnoliUpdate
      20ms  5.56% 83.33%       20ms  5.56%  runtime.madvise
      20ms  5.56% 88.89%       20ms  5.56%  runtime.usleep
      10ms  2.78% 91.67%       10ms  2.78%  runtime.asyncPreempt
      10ms  2.78% 94.44%       10ms  2.78%  runtime.memmove
      10ms  2.78% 97.22%       10ms  2.78%  runtime.scanObject
      10ms  2.78%   100%       10ms  2.78%  runtime.tryDeferToSpanScan
         0     0%   100%       20ms  5.56%  github.com/brook/internal/batch.ComputeCRC
         0     0%   100%       30ms  8.33%  github.com/brook/internal/batch.Validate
         0     0%   100%      150ms 41.67%  github.com/brook/internal/broker.(*Broker).Handle
         0     0%   100%      150ms 41.67%  github.com/brook/internal/broker.(*Broker).handleProduce
```

## pprof Top Heap Inuse
```
File: brook
Type: inuse_space
Time: 2026-12-16 17:46:47 +0530
Showing nodes accounting for 4881.85kB, 100% of 4881.85kB total
Showing top 12 nodes out of 37
      flat  flat%   sum%        cum   cum%
    1539kB 31.52% 31.52%     1539kB 31.52%  runtime.mallocgc
 1184.27kB 24.26% 55.78%  1184.27kB 24.26%  runtime/pprof.StartCPUProfile
  565.76kB 11.59% 67.37%   565.76kB 11.59%  github.com/brook/internal/log.(*Log).AppendWithEpoch
  565.76kB 11.59% 78.96%   565.76kB 11.59%  github.com/brook/internal/wire/native.(*byteReader).readBytes
     515kB 10.55% 89.51%      515kB 10.55%  runtime/metrics.init.0
  512.05kB 10.49%   100%   512.05kB 10.49%  github.com/prometheus/client_golang/prometheus.(*goCollector).Describe
         0     0%   100%   565.76kB 11.59%  github.com/brook/internal/broker.(*Broker).Handle
         0     0%   100%   565.76kB 11.59%  github.com/brook/internal/broker.(*Broker).handleProduce
         0     0%   100%   565.76kB 11.59%  github.com/brook/internal/log.(*Log).Append (inline)
         0     0%   100%  1131.52kB 23.18%  github.com/brook/internal/server.(*Server).Serve.func2
         0     0%   100%  1131.52kB 23.18%  github.com/brook/internal/server.(*Server).handleConn
         0     0%   100%   565.76kB 11.59%  github.com/brook/internal/wire/native.DecodeRequest
```

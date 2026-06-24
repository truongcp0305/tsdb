# 1 Segment file format

+-------+------+---------+---------+---------+
| CRC32 | Op   | KeyLen  | ValLen  | Payload |
+-------+------+---------+---------+---------+
 4 byte  1 byte   4 byte    4 byte

# Run test with pprof

go test -run=^$ -bench=BenchmarkGetMetricRangeTimestamps -memprofile='mem.out'

go tool pprof -http=:8080 mem.out 
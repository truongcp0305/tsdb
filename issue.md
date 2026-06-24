Nếu mục tiêu là luyện lên **Middle → Senior Golang**, thì làm một mini Time-Series Database (TSDB) là đề bài rất hay vì nó đụng tới:

* File I/O
* Concurrency
* Memory management
* WAL (Write Ahead Log)
* Indexing
* Compression
* Query engine
* Benchmarking

Có thể chia thành nhiều level:

---

# Level 1 - TSDB cơ bản

## Yêu cầu

Hỗ trợ API:

```go
type Point struct {
    Timestamp int64
    Value     float64
}

Put(metric string, point Point)
Get(metric string, from, to int64) []Point
```

Ví dụ:

```go
Put("cpu", Point{
    Timestamp: 1717000000,
    Value: 50.5,
})

Put("cpu", Point{
    Timestamp: 1717000001,
    Value: 60.2,
})
```

Query:

```go
Get("cpu", from, to)
```

trả về:

```go
[
 {1717000000, 50.5},
 {1717000001, 60.2},
]
```

---

## Constraint

* 1 triệu point
* Query phải nhanh hơn scan toàn bộ

=> cần index theo timestamp.

---

# Level 2 - WAL

Giống cách làm của:

* InfluxDB
* Prometheus

Khi ghi:

```text
Put()
    ↓
Append WAL
    ↓
Memory
```

Ví dụ WAL:

```text
cpu,1717000000,50.5
cpu,1717000001,60.2
mem,1717000001,80.1
```

Khởi động lại:

```go
ReplayWAL()
```

để khôi phục dữ liệu.

---

# Level 3 - Segment file

Không giữ toàn bộ trong RAM.

Ví dụ:

```text
segment-0001.dat
segment-0002.dat
segment-0003.dat
```

Mỗi segment:

```text
100 MB
```

đầy thì rotate.

---

# Level 4 - Index

Tạo index:

```go
map[string][]Offset
```

Ví dụ:

```text
cpu
 ├─ segment1: offset 0
 ├─ segment1: offset 1024
 ├─ segment2: offset 2048
```

Query:

```go
Get("cpu", from, to)
```

không cần đọc cả file.

---

# Level 5 - Worker Pool Ingestion

API:

```go
Put()
```

không ghi trực tiếp.

Đẩy vào channel:

```go
writeCh <- point
```

Worker:

```go
for p := range writeCh {
    appendWAL(p)
    updateMemTable(p)
}
```

Benchmark:

```text
100k writes/sec
```

---

# Level 6 - Compaction

Giống LSM Tree.

Ban đầu:

```text
segment1
segment2
segment3
segment4
```

Sau compaction:

```text
segment5
```

Loại bỏ:

* duplicate
* expired data

---

# Level 7 - Retention Policy

Ví dụ:

```go
Retention = 7 days
```

Dữ liệu cũ hơn:

```text
segment1
segment2
```

bị xoá tự động.

---

# Level 8 - Compression

Point:

```go
Timestamp int64
Value float64
```

Thông thường:

```text
8 + 8 = 16 bytes
```

1 triệu point:

```text
16 MB
```

Thử:

### Delta Encoding

Timestamp:

```text
1000
1001
1002
1003
```

Lưu:

```text
1000
+1
+1
+1
```

---

### Gorilla Compression

Thuật toán nổi tiếng của:

Meta Platforms

Dùng trong TSDB thực tế.

---

# Level 9 - Query Engine

Hỗ trợ:

```sql
SELECT avg(cpu)
FROM metrics
WHERE time BETWEEN x AND y
```

Các aggregate:

```go
SUM
AVG
MAX
MIN
COUNT
```

Ví dụ:

```go
Query(`
SELECT AVG(cpu)
WHERE time > now()-1h
`)
```

---

# Level 10 - Production-like Challenge

Mục tiêu:

```text
10 triệu point
100k write/sec
100 concurrent readers
```

Yêu cầu:

* WAL
* Segment
* Index
* Compaction
* Compression
* Retention
* Worker Pool

---

Nếu muốn một đề bài sát phỏng vấn Senior Golang hơn, có thể làm:

> "Thiết kế và hiện thực TSDB ingest 200k log/s từ nhiều producer, ghi xuống disk theo mô hình LSM + WAL, hỗ trợ range query theo timestamp với độ phức tạp O(log n)."

Đề này sẽ buộc bạn vận dụng gần như toàn bộ kiến thức về goroutine, channel, batching, memory reuse (`sync.Pool`), file I/O, mmap, indexing và storage engine.

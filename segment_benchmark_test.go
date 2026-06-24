package main

import (
	"testing"
	"tsdb/service"
)

// 4906
func BenchmarkGetRangeFromSegments(b *testing.B) {
	db := service.NewTSDB()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a, err := db.SegmentMgr.GetRangeFromSegments("metric1", 20, 60)
		if err != nil {
			b.Fatalf("GetRangeFromSegments error: %v", err)
		}
		_ = a
	}
}

func BenchmarkLoadSegmentWithOffsets(b *testing.B) {
	db := service.NewTSDB()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a, err := db.SegmentMgr.LoadSegmentWithOffsets("segments\\segment_2.dat", 0, 2368)
		if err != nil {
			b.Fatalf("LoadSegmentWithOffset error: %v", err)
		}
		_ = a
	}
}

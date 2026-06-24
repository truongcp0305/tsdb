package main

import (
	"fmt"
	"os"
	"testing"
	"time"
	"tsdb/model"
	"tsdb/service"
)

func GenerateDataPoints(db *service.TSDB) error {
	for i := 0; i < 7000; i++ {
		if err := db.AddRecord("metric1", int64(i), float64(i)*0.1); err != nil {
			time.Sleep(20 * time.Millisecond)
			if retryErr := db.AddRecord("metric1", int64(i), float64(i)*0.1); retryErr != nil {
				return retryErr
			}
			return err
		}
	}
	return nil
}

func ClearTestData() {
	if err := os.Remove(model.RecordFileName); err != nil && !os.IsNotExist(err) {
		fmt.Printf("Failed to remove test data file: %v\n", err)
	}

	if err := os.RemoveAll(model.SegmentFolder); err != nil {
		fmt.Printf("Failed to remove segment folder %s: %v\n", model.SegmentFolder, err)
	}
}

func BenchmarkGetMetricRangeTimestamps(b *testing.B) {
	db := service.NewTSDB()
	// if err := GenerateDataPoints(db); err != nil {
	// 	b.Fatalf("failed to generate benchmark data: %v", err)
	// }
	// time.Sleep(20 * time.Second) // Ensure all data is flushed to WAL before benchmarking
	// defer ClearTestData()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.GetMetricRangeTimestamps("metric1", 20, 100)
	}
}

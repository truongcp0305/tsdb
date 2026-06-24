package main

import (
	"testing"
	"tsdb/service"
)

func TestQuery(t *testing.T) {
	db := service.NewTSDB()

	result := db.GetMetricRangeTimestamps("metric1", 1, 3)

	if len(result) == 0 {
		t.Fatalf("Expected >1 points, got %d", len(result))
	}

	for _, point := range result {
		t.Logf("Timestamp: %d, Value: %f", point.Timestamp, point.Value)
	}

}

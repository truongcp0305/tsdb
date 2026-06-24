package service

import (
	"testing"
	"tsdb/model"
)

func TestAddAndQueryAllResult(t *testing.T) {
	db := NewTSDB()
	points := []model.Point{
		{Timestamp: 1, Value: 10},
		{Timestamp: 2, Value: 20},
		{Timestamp: 3, Value: 30},
	}
	for _, p := range points {
		if err := db.AddRecord("metric1", p.Timestamp, p.Value); err != nil {
			t.Fatalf("AddRecord error: %v", err)
		}
	}

	result := db.GetMetricRangeTimestamps("metric1", 1, 3)

	if len(result) != 3 {
		t.Fatalf("Expected 3 points, got %d", len(result))
	}
	for i, p := range result {
		if p.Timestamp != points[i].Timestamp || p.Value != points[i].Value {
			t.Errorf("Expected point %v, got %v", points[i], p)
		}
	}
}

func TestAddAndQueryMiddResult(t *testing.T) {
	db := NewTSDB()
	points := []model.Point{
		{Timestamp: 1, Value: 10},
		{Timestamp: 2, Value: 20},
		{Timestamp: 3, Value: 30},
		{Timestamp: 4, Value: 40},
		{Timestamp: 5, Value: 50},
	}

	expected := []model.Point{
		{Timestamp: 2, Value: 20},
		{Timestamp: 3, Value: 30},
		{Timestamp: 4, Value: 40},
	}

	for _, p := range points {
		if err := db.AddRecord("metric1", p.Timestamp, p.Value); err != nil {
			t.Fatalf("AddRecord error: %v", err)
		}
	}

	result := db.GetMetricRangeTimestamps("metric1", 2, 4)

	if len(result) != 3 {
		t.Fatalf("Expected 3 points, got %d", len(result))
	}
	for i, p := range result {
		if p.Timestamp != expected[i].Timestamp || p.Value != expected[i].Value {
			t.Errorf("Expected point %v, got %v", expected[i], p)
		}
	}
}

func TestQuery(t *testing.T) {
	db := NewTSDB()

	result := db.GetMetricRangeTimestamps("mem", 1, 3)

	if len(result) == 0 {
		t.Fatalf("Expected >1 points, got %d", len(result))
	}

}

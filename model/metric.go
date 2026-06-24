package model

type Point struct {
	Op        OpewationType
	Timestamp int64 // primary key
	Value     float64
}

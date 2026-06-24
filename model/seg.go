package model

type SegmentRecord struct {
	CRC32 uint32
	Op    OpewationType
	Key   []byte
	Value []byte
}

type SegmentMetadata struct {
	SegmentKeyMetadata map[string]SegmentKeyMetadata
	CreatedAt          int64
	CompactionLevel    int
}

type SegmentKeyMetadata struct {
	MaxTimestamp int64
	MinTimestamp int64
}

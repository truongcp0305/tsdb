package service

const MaxSegmentComLevel1 = 3

func (s *SegmentManager) CompactionSegments() error {
	// segForComp := ChosseSegmentsForCompaction(s.Segments)

	// for _, seg := range segForComp {

	// }
	return nil
}

func ChosseSegmentsForCompaction(segments []Segment) []Segment {
	result := make([]Segment, 0)
	// get segments level 0
	segLevel0 := make([]Segment, 0)
	for _, seg := range segments {
		if seg.Metadata.CompactionLevel == 0 {
			segLevel0 = append(segLevel0, seg)
		}
	}
	if len(segLevel0) >= 2 {
		result = append(result, segLevel0...)
		return result
	} else {
		return result
	}
}

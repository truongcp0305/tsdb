package service

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"tsdb/model"
	"tsdb/pkg"
)

type Segment struct {
	SegNumber int
	Filename  string
	Indexes   map[string][]model.SegmentIndex // TODO index structure for fast lookup
	Metadata  model.SegmentMetadata
}

type SegmentManager struct {
	Segments []Segment
}

func NewSegmentManager() *SegmentManager {
	sm := &SegmentManager{}
	if err := sm.LoadSegments(); err != nil {
		fmt.Printf("Error loading segments: %v\n", err)
	}
	return sm
}

func (sm *SegmentManager) LoadSegments() error {
	if err := os.MkdirAll(model.SegmentFolder, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(model.SegmentFolder)
	if err != nil {
		return err
	}
	sm.Segments = sm.Segments[:0]
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, model.SegmentFilePrefix) {
			continue
		}
		segmentSuffix, ok := segmentSuffix(name)
		if !ok {
			fmt.Printf("Skipping file with invalid segment name: %s\n", name)
			continue
		}
		filename := filepath.Join(model.SegmentFolder, name)
		metaFilename := filepath.Join(model.SegmentFolder, strings.Replace(name, model.SegmentFilePrefix, model.MetadataFilePrefix, 1))
		metaData, err := sm.LoadSegmentMetadata(metaFilename)
		if err != nil {
			return err
		}
		indexFilename := filepath.Join(model.SegmentFolder, fmt.Sprintf("%s%d.dat", model.IndexFilePrefix, segmentSuffix))
		indexes, err := sm.LoadIndexFile(indexFilename)
		if err != nil {
			fmt.Printf("Warning: failed to load index file %s: %v\n", indexFilename, err)
		}
		segment := Segment{
			Filename:  filename,
			SegNumber: segmentSuffix,
			Indexes:   indexes,
			Metadata:  metaData,
		}
		sm.addSegmentInOrder(segment)
	}
	return nil
}

func (sm *SegmentManager) LoadSegmentMetadata(filename string) (model.SegmentMetadata, error) {
	f, err := os.Open(filename)
	if err != nil {
		return model.SegmentMetadata{}, err
	}
	defer f.Close()
	metadata := model.SegmentMetadata{}
	decoder := gob.NewDecoder(f)
	if err := decoder.Decode(&metadata); err != nil {
		return model.SegmentMetadata{}, err
	}
	return metadata, nil
}

func (sm *SegmentManager) FlushToSegment(immutStorage *map[string]MetricStorage) error {
	filename, fileNumber := sm.NewSegmentFileName()
	metadata, err := sm.WriteSegment(immutStorage, filename, fileNumber)
	if err != nil {
		return err
	}
	sm.addSegmentInOrder(Segment{Filename: filename, Metadata: metadata})
	return nil
}

func (sm *SegmentManager) WriteSegmentMetadata(metadata model.SegmentMetadata, filename string) error {
	f, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer f.Close()
	encoder := gob.NewEncoder(f)
	return encoder.Encode(metadata)
}

func (sm *SegmentManager) addSegmentInOrder(segment Segment) {
	sm.Segments = append(sm.Segments, segment)
	sort.SliceStable(sm.Segments, func(i, j int) bool {
		iSuffix, iOk := segmentSuffix(sm.Segments[i].Filename)
		jSuffix, jOk := segmentSuffix(sm.Segments[j].Filename)

		switch {
		case iOk && jOk:
			return iSuffix > jSuffix
		case iOk:
			return true
		case jOk:
			return false
		default:
			return sm.Segments[i].Filename > sm.Segments[j].Filename
		}
	})
}

func segmentSuffix(filename string) (int, bool) {
	name := filepath.Base(filename)
	if !strings.HasPrefix(name, model.SegmentFilePrefix) {
		return 0, false
	}

	withoutPrefix := strings.TrimPrefix(name, model.SegmentFilePrefix)
	numberPart := strings.TrimSuffix(withoutPrefix, filepath.Ext(withoutPrefix))
	if numberPart == "" {
		return 0, false
	}

	suffix, err := strconv.Atoi(numberPart)
	if err != nil {
		return 0, false
	}

	return suffix, true
}

func (s *SegmentManager) WriteSegment(immutStorage *map[string]MetricStorage, filename string, fileNumber int) (model.SegmentMetadata, error) {
	keyMetadata := make(map[string]model.SegmentKeyMetadata)
	indexing := make(map[string][]model.SegmentIndex)
	w, err := os.Create(filename)
	if err != nil {
		return model.SegmentMetadata{}, err
	}
	count := 0
	for key, storage := range *immutStorage {
		keyMetadata[key] = model.SegmentKeyMetadata{
			MinTimestamp: storage.Points[0].Timestamp,
			MaxTimestamp: storage.Points[len(storage.Points)-1].Timestamp,
		}

		for _, point := range storage.Points {
			index := false
			if count == 0 || count%64 == 0 || count == len(storage.Points)-1 {
				index = true
			}
			if err := s.WriteSegmentRecord(w, point, key, indexing, index); err != nil {
				return model.SegmentMetadata{}, err
			}
			count++

		}
	}

	if err := s.WriteIndexFile(indexing, fmt.Sprintf("%s/%s%d.dat", model.SegmentFolder, model.IndexFilePrefix, fileNumber)); err != nil {
		return model.SegmentMetadata{}, err
	}

	metadata := model.SegmentMetadata{
		SegmentKeyMetadata: keyMetadata,
		CreatedAt:          time.Now().Unix(),
		CompactionLevel:    0,
	}
	if err := s.WriteSegmentMetadata(metadata, fmt.Sprintf("%s/%s%d.dat", model.SegmentFolder, model.MetadataFilePrefix, fileNumber)); err != nil {
		return model.SegmentMetadata{}, err
	}

	s.Segments = append(s.Segments, Segment{
		SegNumber: fileNumber,
		Filename:  filename,
		Indexes:   indexing,
		Metadata:  metadata,
	})

	return metadata, nil
}

func (s *SegmentManager) WriteSegmentRecord(w *os.File, point model.Point, key string, indexing map[string][]model.SegmentIndex, writeIndex bool) error {
	value := make([]byte, 16)
	binary.LittleEndian.PutUint64(value[0:8], uint64(point.Timestamp))
	binary.LittleEndian.PutUint64(value[8:16], math.Float64bits(point.Value))

	if writeIndex {
		// Offsets must point to the beginning of a record (CRC field),
		// because ReadSegmentRecord always reads CRC first.
		currentOffset, err := w.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		if _, exists := indexing[key]; !exists {
			indexing[key] = []model.SegmentIndex{
				{
					Timestamp: point.Timestamp,
					Offset:    currentOffset,
				},
			}
		} else {
			indexing[key] = append(indexing[key], model.SegmentIndex{
				Timestamp: point.Timestamp,
				Offset:    currentOffset,
			})
		}
	}

	record := model.SegmentRecord{
		Key:   []byte(key),
		Value: value,
	}
	var recordBuf bytes.Buffer
	keyLen := uint32(len(record.Key))
	valLen := uint32(len(record.Value))
	if err := recordBuf.WriteByte(byte(point.Op)); err != nil {
		return err
	}
	if err := binary.Write(&recordBuf, binary.LittleEndian, keyLen); err != nil {
		return err
	}
	if err := binary.Write(&recordBuf, binary.LittleEndian, valLen); err != nil {
		return err
	}
	recordBuf.Write(record.Key)
	recordBuf.Write(value)
	crc := crc32.ChecksumIEEE(recordBuf.Bytes())
	if err := binary.Write(w, binary.LittleEndian, crc); err != nil {
		return err
	}

	_, err := w.Write(recordBuf.Bytes())
	if err != nil {
		return err
	}
	return nil
}

func (s *SegmentManager) NewSegmentFileName() (string, int) {
	if err := os.MkdirAll(model.SegmentFolder, 0o755); err != nil {
		return filepath.Join(model.SegmentFolder, fmt.Sprintf("%s1.dat", model.SegmentFilePrefix)), 0
	}

	entries, err := os.ReadDir(model.SegmentFolder)
	if err != nil {
		return filepath.Join(model.SegmentFolder, fmt.Sprintf("%s1.dat", model.SegmentFilePrefix)), 0
	}

	maxSuffix := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()
		if !strings.HasPrefix(name, model.SegmentFilePrefix) {
			continue
		}

		withoutPrefix := strings.TrimPrefix(name, model.SegmentFilePrefix)
		numberPart := strings.TrimSuffix(withoutPrefix, filepath.Ext(withoutPrefix))
		if numberPart == "" {
			continue
		}

		suffix, convErr := strconv.Atoi(numberPart)
		if convErr != nil {
			continue
		}

		if suffix > maxSuffix {
			maxSuffix = suffix
		}
	}

	nextSuffix := maxSuffix + 1
	return filepath.Join(model.SegmentFolder, fmt.Sprintf("%s%d.dat", model.SegmentFilePrefix, nextSuffix)), nextSuffix
}

func (s *SegmentManager) GetRangeFromSegments(key string, start, end int64) ([]model.Point, error) {
	results := []model.Point{}
	for _, segment := range s.Segments {
		if meta, exists := segment.Metadata.SegmentKeyMetadata[key]; exists {
			if meta.MaxTimestamp < start || meta.MinTimestamp > end {
				continue
			}
			cacheStart, cacheEnd, cacheHit := s.GetCacheOffset(segment.SegNumber, key, start, end)
			var segData map[uint64][]model.Point
			var err error
			if cacheHit {
				segData, err = s.LoadSegmentWithOffsets2(segment.Filename, cacheStart, cacheEnd)
			} else {
				segData, err = s.LoadSegmentData(segment.Filename)
			}
			if err != nil {
				return nil, err
			}
			getForm := start
			getTo := end
			if getTo > meta.MaxTimestamp {
				getTo = 0
			}
			if getForm < meta.MinTimestamp {
				getForm = 0
			}
			points, err := s.GetRangeInFile(segData, key, getForm, getTo)
			if err != nil {
				return nil, err
			}
			results = append(results, points...)
		}
	}
	return results, nil
}

func (s *SegmentManager) GetRangeInFile(segData map[uint64][]model.Point, key string, start, end int64) ([]model.Point, error) {
	keyHash := pkg.HashBytes([]byte(key))
	points, exists := segData[keyHash]
	if !exists {
		return nil, fmt.Errorf("key not found in segment")
	}
	var left, right int
	if start != 0 {
		left = sort.Search(len(points), func(i int) bool {
			return points[i].Timestamp >= start
		})
	} else {
		left = 0
	}
	if end != 0 {
		right = sort.Search(len(points), func(i int) bool {
			return points[i].Timestamp > end
		})
	} else {
		right = len(points) - 1
	}
	return points[left:right], nil
}

func (s *SegmentManager) LoadSegmentData(filename string) (map[uint64][]model.Point, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	data := make(map[uint64][]model.Point)
	recordBuf := bytes.NewBuffer(nil)
	var crc uint32
	var keyLen uint32
	var valLen uint32
	var headerBuf [13]byte
	var op model.OpewationType
	keyBuf := make([]byte, 512)
	valBuf := make([]byte, 512)
	for {
		if _, err := io.ReadFull(f, headerBuf[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		crc = binary.LittleEndian.Uint32(headerBuf[0:4])
		op = model.OpewationType(headerBuf[4])
		keyLen = binary.LittleEndian.Uint32(headerBuf[5:9])
		valLen = binary.LittleEndian.Uint32(headerBuf[9:13])

		keyBuf = keyBuf[:keyLen]
		if _, err := io.ReadFull(f, keyBuf); err != nil {
			return nil, err
		}
		valBuf = valBuf[:valLen]
		if _, err := io.ReadFull(f, valBuf); err != nil {
			return nil, err
		}
		recordBuf.Reset()
		recordBuf.WriteByte(byte(op))
		binary.Write(recordBuf, binary.LittleEndian, keyLen)
		binary.Write(recordBuf, binary.LittleEndian, valLen)
		recordBuf.Write(keyBuf)
		recordBuf.Write(valBuf)
		if crc32.ChecksumIEEE(recordBuf.Bytes()) != crc {
			return nil, fmt.Errorf("checksum mismatch")
		}

		timeS := int64(binary.LittleEndian.Uint64(valBuf[0:8]))
		val := math.Float64frombits(binary.LittleEndian.Uint64(valBuf[8:16]))
		point := model.Point{
			Timestamp: timeS,
			Value:     val,
		}
		keyHash := pkg.HashBytes(keyBuf)
		data[keyHash] = append(data[keyHash], point)
	}
	return data, nil
}

func (s *SegmentManager) LoadSegmentWithOffsets(filename string, startOffset, endOffset int64) (map[uint64][]model.Point, error) {
	// go func() {
	// 	res, err := s.LoadSegmentWithOffsets2(filename, startOffset, endOffset)
	// 	if err != nil {
	// 		fmt.Printf("Error loading segment with offsets: %v\n", err)
	// 	}
	// 	for key, points := range res {
	// 		fmt.Printf("Loaded %d points for key %s from segment with offsets\n", len(points), key)
	// 	}
	// }()
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
		return nil, err
	}
	data := make(map[uint64][]model.Point)
	recordBuf := bytes.NewBuffer(nil)
	var crc uint32
	var keyLen uint32
	var valLen uint32
	var headerBuf [13]byte
	var op model.OpewationType
	keyBuf := make([]byte, 512)
	valBuf := make([]byte, 512)
	for {
		currentOffset, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, err
		}
		if currentOffset >= endOffset {
			break
		}
		if _, err := io.ReadFull(f, headerBuf[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		crc = binary.LittleEndian.Uint32(headerBuf[0:4])
		op = model.OpewationType(headerBuf[4])
		keyLen = binary.LittleEndian.Uint32(headerBuf[5:9])
		valLen = binary.LittleEndian.Uint32(headerBuf[9:13])

		keyBuf = keyBuf[:keyLen]
		if _, err := io.ReadFull(f, keyBuf); err != nil {
			return nil, err
		}
		valBuf = valBuf[:valLen]
		if _, err := io.ReadFull(f, valBuf); err != nil {
			return nil, err
		}
		recordBuf.Reset()
		recordBuf.WriteByte(byte(op))
		binary.Write(recordBuf, binary.LittleEndian, keyLen)
		binary.Write(recordBuf, binary.LittleEndian, valLen)
		recordBuf.Write(keyBuf)
		recordBuf.Write(valBuf)
		if crc32.ChecksumIEEE(recordBuf.Bytes()) != crc {
			return nil, fmt.Errorf("checksum mismatch")
		}

		timeS := int64(binary.LittleEndian.Uint64(valBuf[0:8]))
		val := math.Float64frombits(binary.LittleEndian.Uint64(valBuf[8:16]))
		point := model.Point{
			Timestamp: timeS,
			Value:     val,
		}
		keyHash := pkg.HashBytes(keyBuf)
		data[keyHash] = append(data[keyHash], point)
	}
	return data, nil
}

type ParseJob struct {
	SegFilename string
	StartOffset int64
	EndOffset   int64
}

func (s *SegmentManager) LoadSegmentWithOffsets2(filename string, startOffset, endOffset int64) (map[uint64][]model.Point, error) {
	result := map[uint64][]model.Point{}
	numWorkers := 5

	wg := sync.WaitGroup{}
	wg.Add(numWorkers)

	jobChan := make(chan ParseJob, 100)
	resultChan := make(chan model.SegmentRecord, 100)
	for range numWorkers {
		go ParseRecordWorker(jobChan, resultChan, &wg)
	}

	go ParseRecordBoundaryWorker(filename, startOffset, endOffset, jobChan)

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	for {
		record, ok := <-resultChan
		if !ok {
			break
		}
		keyHash := pkg.HashBytes(record.Key)
		timeS := int64(binary.LittleEndian.Uint64(record.Value[0:8]))
		val := math.Float64frombits(binary.LittleEndian.Uint64(record.Value[8:16]))
		point := model.Point{
			Timestamp: timeS,
			Value:     val,
		}
		result[keyHash] = append(result[keyHash], point)
	}
	return result, nil
}

func ParseRecordWorker(jobChan <-chan ParseJob, resultChan chan<- model.SegmentRecord, wg *sync.WaitGroup) {
	const HeaderSize = 13
	defer wg.Done()

	for job := range jobChan {
		f, err := os.Open(job.SegFilename)
		if err != nil {
			return
		}
		defer f.Close()
		if _, err := f.Seek(job.StartOffset, io.SeekStart); err != nil {
			return
		}

		chunk := make([]byte, job.EndOffset-job.StartOffset)
		if _, err := io.ReadFull(f, chunk); err != nil {
			return
		}
		currentOffset := 0
		header := make([]byte, HeaderSize)
		recordBuf := bytes.NewBuffer(nil)

		var crc uint32
		var op model.OpewationType
		var keyLen uint32
		var valLen uint32
		keyBuf := make([]byte, 512)
		payloadBuf := make([]byte, 512)
		valueBuf := make([]byte, 512)
		for {
			payloadOs := currentOffset + HeaderSize
			if currentOffset >= len(chunk) {
				break
			}
			header = chunk[currentOffset:payloadOs]
			crc = binary.LittleEndian.Uint32(header[0:4])
			op = model.OpewationType(header[4])
			keyLen = binary.LittleEndian.Uint32(header[5:9])
			valLen = binary.LittleEndian.Uint32(header[9:13])
			endPhase := payloadOs + int(keyLen) + int(valLen)
			payloadBuf = chunk[payloadOs:endPhase]
			keyBuf = payloadBuf[:keyLen]
			valueBuf = payloadBuf[keyLen:]

			recordBuf.Reset()
			recordBuf.WriteByte(byte(op))
			binary.Write(recordBuf, binary.LittleEndian, keyLen)
			binary.Write(recordBuf, binary.LittleEndian, valLen)
			recordBuf.Write(keyBuf)
			recordBuf.Write(valueBuf)
			if crc32.ChecksumIEEE(recordBuf.Bytes()) != crc {
				currentOffset = currentOffset + HeaderSize + int(keyLen) + int(valLen)
				continue
			}

			segRecord := model.SegmentRecord{
				CRC32: crc,
				Op:    op,
				Key:   keyBuf,
				Value: valueBuf,
			}

			resultChan <- segRecord
			currentOffset = currentOffset + HeaderSize + int(keyLen) + int(valLen)
		}
	}
}

func ParseRecordBoundaryWorker(segFilename string, startOffset, endOffset int64, result chan ParseJob) {
	defer close(result)
	f, err := os.Open(segFilename)
	if err != nil {
		return
	}
	defer f.Close()
	if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
		return
	}
	const HeaderSize = 13

	startChunk := uint32(startOffset)
	currentOffset := startChunk
	recordCounter := 0

	header := make([]byte, HeaderSize)

	for {
		_, err := io.ReadFull(f, header)
		if err != nil {
			fmt.Println("error when read from file")
			return
		}
		keyLen := binary.LittleEndian.Uint32(header[5:9])
		valLen := binary.LittleEndian.Uint32(header[9:13])
		currentOffset = currentOffset + HeaderSize + keyLen + valLen
		recordCounter += 1

		if recordCounter == 100 {
			recordCounter = 0

			job := ParseJob{
				SegFilename: segFilename,
				StartOffset: int64(startChunk),
				EndOffset:   int64(currentOffset),
			}
			result <- job

			startChunk = currentOffset
			if currentOffset >= uint32(endOffset) {
				break
			}

		} else if currentOffset >= uint32(endOffset) {
			job := ParseJob{
				SegFilename: segFilename,
				StartOffset: int64(startChunk),
				EndOffset:   int64(currentOffset),
			}
			result <- job
			break
		}

		if _, err := f.Seek(int64(currentOffset), io.SeekStart); err != nil {
			fmt.Println("error when seek from file")
			return
		}
	}

}

// func ReadSegmentRecord(r *os.File) (*model.SegmentRecord, error) {
// 	var crc uint32
// 	if err := binary.Read(r, binary.LittleEndian, &crc); err != nil {
// 		return nil, err
// 	}
// 	var keyLen uint32
// 	if err := binary.Read(r, binary.LittleEndian, &keyLen); err != nil {
// 		return nil, err
// 	}
// 	var valLen uint32
// 	if err := binary.Read(r, binary.LittleEndian, &valLen); err != nil {
// 		return nil, err
// 	}
// 	key := make([]byte, keyLen)
// 	if _, err := r.Read(key); err != nil {
// 		return nil, err
// 	}
// 	value := make([]byte, valLen)
// 	if _, err := r.Read(value); err != nil {
// 		return nil, err
// 	}
// 	recordBuf := bytes.NewBuffer(nil)
// 	binary.Write(recordBuf, binary.LittleEndian, keyLen)
// 	binary.Write(recordBuf, binary.LittleEndian, valLen)
// 	recordBuf.Write(key)
// 	recordBuf.Write(value)
// 	if crc32.ChecksumIEEE(recordBuf.Bytes()) != crc {
// 		return nil, fmt.Errorf("checksum mismatch")
// 	}
// 	return &model.SegmentRecord{
// 		Key:   key,
// 		Value: value,
// 	}, nil
// }

func (s *SegmentManager) WriteIndexFile(index map[string][]model.SegmentIndex, filename string) error {
	f, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer f.Close()
	encoder := gob.NewEncoder(f)
	return encoder.Encode(index)
}

func (s *SegmentManager) LoadIndexFile(filename string) (map[string][]model.SegmentIndex, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var index map[string][]model.SegmentIndex
	decoder := gob.NewDecoder(f)
	if err := decoder.Decode(&index); err != nil {
		return nil, err
	}
	return index, nil
}

func (s *SegmentManager) GetCacheOffset(sNumber int, key string, start, end int64) (int64, int64, bool) {
	startOffset := int64(-1)
	endOffset := int64(-1)
	for _, segment := range s.Segments {
		if _, exists := segment.Metadata.SegmentKeyMetadata[key]; exists {
			if segment.SegNumber != sNumber {
				continue
			}
			for _, idx := range segment.Indexes[key] {
				if idx.Timestamp >= end {
					endOffset = idx.Offset
					break
				}
				if idx.Timestamp <= start {
					startOffset = idx.Offset
				}
			}
		}
	}
	if startOffset != -1 && endOffset != -1 {
		return startOffset, endOffset, true
	} else {
		return -1, -1, false
	}
}

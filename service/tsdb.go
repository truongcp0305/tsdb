package service

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"tsdb/model"
)

type WriteJob struct {
	Op        model.OpewationType
	Key       string
	Timestamp int64
	Value     float64
}

type MetricStorage struct {
	Key    string
	Points []model.Point
}

type TSDB struct {
	rwMu          sync.RWMutex
	flushMu       sync.Mutex
	walSeq        atomic.Uint64
	ActiveStorage map[string]MetricStorage
	ImmutStorage  *map[string]MetricStorage
	SegmentMgr    *SegmentManager
	writeChan     chan WriteJob
}

func (db *TSDB) putRecordToWAL(key string, point model.Point) error {
	walFile := db.currentWALFileName()
	return WriteRecordToWAL(walFile, key, point)
}

func NewTSDB() *TSDB {
	db := &TSDB{
		ActiveStorage: make(map[string]MetricStorage),
		SegmentMgr:    NewSegmentManager(),
	}
	db.RunWriteWorkers()
	return db
}

func (db *TSDB) RunWriteWorkers() error {
	const numWorker = 5
	writeChan := make(chan WriteJob, 10_000)
	db.writeChan = writeChan
	for range numWorker {
		go db.WriteRecordWorker(writeChan)
	}
	return nil
}

func (db *TSDB) AddRecord(key string, times int64, value float64) error {
	job := WriteJob{
		Op:        model.OpSet,
		Key:       key,
		Timestamp: times,
		Value:     value,
	}
	select {
	case db.writeChan <- job:
	default:
		return fmt.Errorf("write channel is full, cannot add record")
	}
	return nil
}

func (db *TSDB) WriteRecordWorker(writeCh chan WriteJob) {
	for p := range writeCh {
		point := model.Point{
			Op:        p.Op,
			Timestamp: p.Timestamp,
			Value:     p.Value,
		}
		db.appendWAL(p.Key, point)
		db.updateMemTable(p.Key, point)
	}
}

func (db *TSDB) updateMemTable(key string, p model.Point) {
	db.rwMu.Lock()
	defer db.rwMu.Unlock()
	if storage, exists := db.ActiveStorage[key]; exists {
		insertSorted(&storage, p)
		db.ActiveStorage[key] = storage
	} else {
		db.ActiveStorage[key] = MetricStorage{
			Key:    key,
			Points: []model.Point{p},
		}
	}
}

func (db *TSDB) appendWAL(key string, p model.Point) error {
	if err := db.putRecordToWAL(key, p); err != nil {
		return err
	}
	randCheck := rand.Intn(model.FlushThreshold)
	if randCheck < 5 {
		db.checkFlushToSegment()
	}
	return nil
}

func insertSorted(storage *MetricStorage, point model.Point) {
	pos := sort.Search(len(storage.Points), func(i int) bool {
		return storage.Points[i].Timestamp >= point.Timestamp
	})

	if pos > 0 && storage.Points[pos-1].Timestamp == point.Timestamp {
		pos = pos - 1 // update existing point
	} else {
		storage.Points = append(storage.Points, model.Point{}) // tăng size
		copy(storage.Points[pos+1:], storage.Points[pos:])     // dịch phải
	}
	storage.Points[pos] = point // chèn điểm mới
}

func (db *TSDB) GetMetricRangeTimestamps(key string, start, end int64) []model.Point {
	db.rwMu.RLock()
	defer db.rwMu.RUnlock()
	if end < start {
		return []model.Point{}
	}

	deletedRecords := []int64{}

	var activeResults []model.Point
	if storage, exists := db.ActiveStorage[key]; exists {
		left := sort.Search(len(storage.Points), func(i int) bool {
			return storage.Points[i].Timestamp >= start
		})
		right := sort.Search(len(storage.Points), func(i int) bool {
			return storage.Points[i].Timestamp > end
		})
		activeResults = storage.Points[left:right]
	}
	segmentResults, err := db.SegmentMgr.GetRangeFromSegments(key, start, end)
	if err != nil {
		segmentResults = nil
	}
	mergedByTs := make(map[int64]model.Point, len(segmentResults)+len(activeResults))
	for _, point := range segmentResults {
		if point.Op == model.OpDel {
			deletedRecords = append(deletedRecords, point.Timestamp)
			continue
		}
		mergedByTs[point.Timestamp] = point
	}
	for _, point := range activeResults {
		if point.Op == model.OpDel {
			deletedRecords = append(deletedRecords, point.Timestamp)
			continue
		}
		// Active memory is newer than segment data, so overwrite same timestamp.
		mergedByTs[point.Timestamp] = point
	}

	result := make([]model.Point, 0, len(mergedByTs))
	for _, point := range mergedByTs {
		result = append(result, point)
	}

	for _, delTs := range deletedRecords {
		delete(mergedByTs, delTs)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Timestamp < result[j].Timestamp
	})

	return result
}

func (db *TSDB) LoadFromWAL() error {
	db.rwMu.Lock()
	defer db.rwMu.Unlock()
	return ReplayAllWALRecords(db.ActiveStorage)
}

func (db *TSDB) checkFlushToSegment() {
	db.flushMu.Lock()
	defer db.flushMu.Unlock()

	pointsCount := 0
	db.rwMu.Lock()
	for _, storage := range db.ActiveStorage {
		pointsCount += len(storage.Points)
	}

	if pointsCount < model.FlushThreshold {
		db.rwMu.Unlock()
		return
	}

	oldStorage := db.ActiveStorage
	db.ImmutStorage = &oldStorage
	db.ActiveStorage = make(map[string]MetricStorage)
	db.rwMu.Unlock()

	if err := db.rotateWALFile(); err != nil {
		fmt.Printf("Error rotating WAL: %v\n", err)
	}

	if err := db.SegmentMgr.FlushToSegment(db.ImmutStorage); err != nil {
		fmt.Printf("Error flushing to segment: %v\n", err)
		return
	}
}

func (db *TSDB) currentWALFileName() string {
	seq := db.walSeq.Load()
	if seq == 0 {
		return filepath.Join(model.DataFolder, model.RecordFileName)
	}
	return fmt.Sprintf("record_%d.data", seq)
}

func (db *TSDB) rotateWALFile() error {
	db.walSeq.Add(1)
	file, err := OpenCurrentWALForAppend(db.currentWALFileName())
	if err != nil {
		return err
	}
	return file.Close()
}

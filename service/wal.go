package service

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"tsdb/model"
	"tsdb/pkg"
)

func OpenCurrentWALForAppend(filePath string) (*os.File, error) {
	return os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
}

func ReplayAllWALRecords(db map[string]MetricStorage) error {
	walFiles, err := listWALFiles()
	if err != nil {
		return err
	}

	for _, walFile := range walFiles {
		if err := ReplayRecords(walFile, db); err != nil {
			return fmt.Errorf("replay WAL %s failed: %w", walFile, err)
		}
	}

	return nil
}

func listWALFiles() ([]string, error) {
	matches, err := filepath.Glob("record*.data")
	if err != nil {
		return nil, err
	}

	type walFile struct {
		name string
		seq  int
	}

	files := make([]walFile, 0, len(matches))
	for _, match := range matches {
		base := filepath.Base(match)
		seq, ok := walSequence(base)
		if !ok {
			continue
		}
		files = append(files, walFile{name: match, seq: seq})
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].seq < files[j].seq
	})

	result := make([]string, 0, len(files))
	for _, f := range files {
		result = append(result, f.name)
	}

	return result, nil
}

func walSequence(name string) (int, bool) {
	if name == filepath.Join(model.DataFolder, model.RecordFileName) {
		return 0, true
	}

	if !strings.HasPrefix(name, "record_") || !strings.HasSuffix(name, ".data") {
		return 0, false
	}

	raw := strings.TrimSuffix(strings.TrimPrefix(name, "record_"), ".data")
	if raw == "" {
		return 0, false
	}

	seq, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false
	}

	return seq, true
}

func ReplayRecords(filePath string, db map[string]MetricStorage) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()
	for {
		rec, err := ReadRecord(file)

		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			// TODO handle error: log and skip, or stop replaying
			return err
		}

		switch rec.Op {
		case byte(model.OpSet):
			var point model.Point
			timeS, err := pkg.ParseByteInt64(rec.Value[0:8])
			if err != nil {
				return err
			}
			val, err := pkg.ParseFloatByte64(rec.Value[8:16])
			if err != nil {
				return err
			}
			point.Timestamp = timeS
			point.Value = val
			if storage, exists := db[string(rec.Key)]; exists {
				insertSorted(&storage, point)
				db[string(rec.Key)] = storage
			} else {
				db[string(rec.Key)] = MetricStorage{
					Key:    string(rec.Key),
					Points: []model.Point{point},
				}
			}

		case byte(model.OpDel):
			delete(db, string(rec.Key))
		}
	}
	return nil
}

func WriteRecordToWAL(filePath string, key string, pts model.Point) error {
	file, err := OpenCurrentWALForAppend(filePath)
	if err != nil {
		return err
	}

	var val []byte
	val = append(val, byte(pts.Timestamp), byte(pts.Value))
	defer file.Close()
	var buf bytes.Buffer
	keyLen := uint32(len(key))
	valLen := uint32(len(val))
	binary.Write(&buf, binary.LittleEndian, byte(pts.Op))
	binary.Write(&buf, binary.LittleEndian, keyLen)
	binary.Write(&buf, binary.LittleEndian, valLen)
	buf.Write([]byte(key))
	crc := crc32.ChecksumIEEE(buf.Bytes())
	encoder := gob.NewEncoder(&buf)
	if err := encoder.Encode(pts); err != nil {
		return err
	}

	if err := binary.Write(file, binary.LittleEndian, crc); err != nil {
		return err
	}

	_, err = file.Write(buf.Bytes())
	return err
}

func ReadRecord(r io.Reader) (model.Record, error) {
	var rec model.Record
	var crc uint32
	if err := binary.Read(r, binary.LittleEndian, &crc); err != nil {
		return rec, err
	}
	var op byte
	if err := binary.Read(r, binary.LittleEndian, &op); err != nil {
		return rec, err
	}
	var keyLen uint32
	if err := binary.Read(r, binary.LittleEndian, &keyLen); err != nil {
		return rec, err
	}
	var valLen uint32
	if err := binary.Read(r, binary.LittleEndian, &valLen); err != nil {
		return rec, err
	}
	key := make([]byte, keyLen)
	if _, err := io.ReadFull(r, key); err != nil {
		return rec, err
	}
	value := make([]byte, valLen)
	if _, err := io.ReadFull(r, value); err != nil {
		return rec, err
	}
	buf := bytes.NewBuffer(nil)
	binary.Write(buf, binary.LittleEndian, op)
	binary.Write(buf, binary.LittleEndian, keyLen)
	binary.Write(buf, binary.LittleEndian, valLen)
	buf.Write(key)
	buf.Write(value)
	if crc32.ChecksumIEEE(buf.Bytes()) != crc {
		return rec, io.ErrUnexpectedEOF
	}
	rec.Op = op
	rec.Key = key
	rec.Value = value
	return rec, nil
}

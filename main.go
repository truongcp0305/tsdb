package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
	"tsdb/model"
	"tsdb/service"
)

func main() {
	_, err := os.Stat(model.SegmentFolder)
	if os.IsNotExist(err) {
		if err := os.Mkdir(model.SegmentFolder, 0o755); err != nil {
			fmt.Println("Failed to create segment folder:", err)
			return
		}
	} else if err != nil {
		fmt.Println("Failed to check segment folder:", err)
		return
	}

	db := service.NewTSDB()
	start := time.Now()
	fmt.Println("Loading data from WAL...")
	if err := db.LoadFromWAL(); err != nil {
		fmt.Println("WAL load error:", err)
		fmt.Println("Continue with empty in-memory storage.")
	}
	fmt.Println("WAL load finished in", time.Since(start))

	// for i := 0; i < 210; i++ {
	// 	db.AddRecord("mem", model.Point{Timestamp: int64(i), Value: float64(i)})
	// }

	reader := bufio.NewReader(os.Stdin)
	fmt.Println("TSDB CLI is ready.")

	for {
		fmt.Println()
		fmt.Println("Select an option:")
		fmt.Println("1) Add point")
		fmt.Println("2) Query range")
		fmt.Println("3) List metrics")
		fmt.Println("4) List indexing segments")
		fmt.Println("5) Exit")

		choice, err := prompt(reader, "Your choice: ")
		if err != nil {
			fmt.Println("Read input error:", err)
			continue
		}

		switch choice {
		case "1":
			metric, point, ok := readPointInput(reader)
			if !ok {
				continue
			}

			if err := db.AddRecord(metric, point.Timestamp, point.Value); err != nil {
				fmt.Println("Add point failed:", err)
				continue
			}

			fmt.Println("Point added successfully.")

		case "2":
			metric, from, to, ok := readQueryInput(reader)
			if !ok {
				continue
			}

			points := db.GetMetricRangeTimestamps(metric, from, to)
			if len(points) == 0 {
				fmt.Println("No points found. Note: current query requires from/to timestamps to exist exactly.")
				continue
			}

			fmt.Println("Query result:")
			for _, point := range points {
				fmt.Printf("- timestamp=%d value=%f\n", point.Timestamp, point.Value)
			}

		case "3":
			if len(db.ActiveStorage) == 0 {
				fmt.Println("No metrics available.")
				continue
			}

			fmt.Println("Metrics in memory:")
			for key, storage := range db.ActiveStorage {
				fmt.Printf("- %s (%d points)\n", key, len(storage.Points))
			}

		case "4":
			if len(db.SegmentMgr.Segments) == 0 {
				fmt.Println("No segments available.")
				continue
			}
			for _, segment := range db.SegmentMgr.Segments {
				fmt.Printf("- Segment %d: file=%s, indexes=%d\n", segment.SegNumber, segment.Filename, len(segment.Indexes))
				for key, idx := range segment.Indexes {
					for _, index := range idx {
						fmt.Printf("  - Metric: %s, Timestamp range offset:  [%d, %d]\n", key, index.Timestamp, index.Offset)
					}
				}
			}

		case "5":
			fmt.Println("Bye.")
			return

		default:
			fmt.Println("Invalid option, please choose 1, 2, 3 or 4.")
		}
	}
}

func prompt(reader *bufio.Reader, label string) (string, error) {
	fmt.Print(label)
	input, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}

	return strings.TrimSpace(input), nil
}

func readPointInput(reader *bufio.Reader) (string, model.Point, bool) {
	metric, err := prompt(reader, "Metric name: ")
	if err != nil {
		fmt.Println("Read metric error:", err)
		return "", model.Point{}, false
	}
	if metric == "" {
		fmt.Println("Metric cannot be empty.")
		return "", model.Point{}, false
	}

	tsRaw, err := prompt(reader, "Timestamp (int64): ")
	if err != nil {
		fmt.Println("Read timestamp error:", err)
		return "", model.Point{}, false
	}
	ts, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		fmt.Println("Invalid timestamp.")
		return "", model.Point{}, false
	}

	valueRaw, err := prompt(reader, "Value (float64): ")
	if err != nil {
		fmt.Println("Read value error:", err)
		return "", model.Point{}, false
	}
	value, err := strconv.ParseFloat(valueRaw, 64)
	if err != nil {
		fmt.Println("Invalid value.")
		return "", model.Point{}, false
	}

	return metric, model.Point{Timestamp: ts, Value: value}, true
}

func readQueryInput(reader *bufio.Reader) (string, int64, int64, bool) {
	metric, err := prompt(reader, "Metric name: ")
	if err != nil {
		fmt.Println("Read metric error:", err)
		return "", 0, 0, false
	}
	if metric == "" {
		fmt.Println("Metric cannot be empty.")
		return "", 0, 0, false
	}

	fromRaw, err := prompt(reader, "From timestamp (int64): ")
	if err != nil {
		fmt.Println("Read from error:", err)
		return "", 0, 0, false
	}
	from, err := strconv.ParseInt(fromRaw, 10, 64)
	if err != nil {
		fmt.Println("Invalid from timestamp.")
		return "", 0, 0, false
	}

	toRaw, err := prompt(reader, "To timestamp (int64): ")
	if err != nil {
		fmt.Println("Read to error:", err)
		return "", 0, 0, false
	}
	to, err := strconv.ParseInt(toRaw, 10, 64)
	if err != nil {
		fmt.Println("Invalid to timestamp.")
		return "", 0, 0, false
	}

	if from > to {
		fmt.Println("From timestamp must be <= to timestamp.")
		return "", 0, 0, false
	}

	return metric, from, to, true
}

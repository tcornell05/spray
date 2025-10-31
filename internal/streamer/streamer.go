package streamer

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/itchyny/gojq"
	"github.com/tcornell05/spray/internal/augmenter"
	"github.com/tcornell05/spray/internal/fetcher"
	"github.com/tcornell05/spray/internal/scrambler"
)

// FileStreamer handles streaming files with prefetching and filtering
type FileStreamer struct {
	fetcher       *fetcher.GCSFetcher
	files         []fetcher.FileInfo
	prefetchCount int
	jqSelect      string
	jqFilter      string
	selectQuery   *gojq.Query
	filterQuery   *gojq.Query
	scrambler     *scrambler.Scrambler
	augmenter     *augmenter.Augmenter
	random        bool
}

// NewFileStreamer creates a new file streamer
func NewFileStreamer(f *fetcher.GCSFetcher, files []fetcher.FileInfo, prefetchCount int, jqSelect string, jqFilter string, scrambleFields string, scramblePrefix string, scrambleSuffix string, augmentPath string, augmentJSON string, random bool) *FileStreamer {
	// Compile jq select query
	selectQuery, err := gojq.Parse(jqSelect)
	if err != nil {
		log.Fatalf("Invalid jq select expression: %v", err)
	}

	// Compile jq filter query if provided
	var filterQuery *gojq.Query
	if jqFilter != "" {
		filterQuery, err = gojq.Parse(jqFilter)
		if err != nil {
			log.Fatalf("Invalid jq filter expression: %v", err)
		}
	}

	// Create augmenter
	aug, err := augmenter.NewAugmenter(augmentPath, augmentJSON)
	if err != nil {
		log.Fatalf("Invalid augment configuration: %v", err)
	}

	return &FileStreamer{
		fetcher:       f,
		files:         files,
		prefetchCount: prefetchCount,
		jqSelect:      jqSelect,
		jqFilter:      jqFilter,
		selectQuery:   selectQuery,
		filterQuery:   filterQuery,
		scrambler:     scrambler.NewScrambler(scrambleFields, scramblePrefix, scrambleSuffix),
		augmenter:     aug,
		random:        random,
	}
}

// GetSamples fetches sample records from the first file for preview
func (s *FileStreamer) GetSamples(ctx context.Context, count int) ([][]byte, error) {
	if len(s.files) == 0 {
		return nil, fmt.Errorf("no files to sample")
	}

	// Get the first file
	reader, err := s.fetcher.StreamFile(ctx, s.files[0].Name)
	if err != nil {
		return nil, fmt.Errorf("failed to open first file: %w", err)
	}
	defer reader.Close()

	scanner := bufio.NewScanner(reader)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 10*1024*1024)

	var samples [][]byte
	lineNum := 0

	for scanner.Scan() && len(samples) < count {
		lineNum++
		line := scanner.Bytes()

		if len(line) == 0 {
			continue
		}

		// Parse JSON
		var obj interface{}
		if err := json.Unmarshal(line, &obj); err != nil {
			log.Printf("Skipping line %d (parse error): %v", lineNum, err)
			continue
		}

		// Apply jq select
		selected, err := s.applyJQQuery(s.selectQuery, obj)
		if err != nil {
			log.Printf("Skipping line %d (select error): %v", lineNum, err)
			continue
		}

		// Skip if select returns null/false
		if selected == nil {
			continue
		}

		// Apply jq filter if configured (on selected data)
		if s.filterQuery != nil {
			filterResult, err := s.applyJQQuery(s.filterQuery, selected)
			if err != nil {
				log.Printf("Skipping line %d (filter error): %v", lineNum, err)
				continue
			}
			// Skip if filter returns null/false
			if filterResult == nil || filterResult == false {
				continue
			}
		}

		// Convert back to JSON
		output, err := json.Marshal(selected)
		if err != nil {
			log.Printf("Skipping line %d (marshal error): %v", lineNum, err)
			continue
		}

		// Scramble fields if configured
		output, err = s.scrambler.Scramble(output)
		if err != nil {
			log.Printf("Skipping line %d (scramble error): %v", lineNum, err)
			continue
		}

		// Augment if configured
		output, err = s.augmenter.Augment(output)
		if err != nil {
			log.Printf("Skipping line %d (augment error): %v", lineNum, err)
			continue
		}

		samples = append(samples, output)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading file: %w", err)
	}

	return samples, nil
}

// Stream starts streaming records from files with smart prefetching
func (s *FileStreamer) Stream(ctx context.Context) <-chan []byte {
	recordChan := make(chan []byte, 100)

	go func() {
		defer close(recordChan)

		if s.random {
			// Random sampling: collect all records first, shuffle, then stream
			s.streamRandom(ctx, recordChan)
		} else {
			// Sequential processing: stream as we go
			s.streamSequential(ctx, recordChan)
		}
	}()

	return recordChan
}

// streamSequential processes files sequentially
func (s *FileStreamer) streamSequential(ctx context.Context, recordChan chan<- []byte) {
	// Prefetch channel for downloaded files
	prefetchChan := make(chan fileData, s.prefetchCount)

	var wg sync.WaitGroup

	// Start prefetcher goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(prefetchChan)
		s.prefetchFiles(ctx, prefetchChan)
	}()

	// Process prefetched files
	for fileData := range prefetchChan {
		if fileData.err != nil {
			log.Printf("Error fetching file %s: %v", fileData.name, fileData.err)
			continue
		}

		s.processFile(ctx, fileData, recordChan)
	}

	wg.Wait()
}

// streamRandom collects all records, shuffles them, then streams
func (s *FileStreamer) streamRandom(ctx context.Context, recordChan chan<- []byte) {
	log.Println("Collecting all records for random sampling...")

	// Collect all records
	var allRecords [][]byte
	tempChan := make(chan []byte, 1000)

	// Process files and collect records
	go func() {
		defer close(tempChan)
		s.streamSequential(ctx, tempChan)
	}()

	for record := range tempChan {
		allRecords = append(allRecords, record)
	}

	log.Printf("Collected %d records, shuffling...", len(allRecords))

	// Shuffle records
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	rng.Shuffle(len(allRecords), func(i, j int) {
		allRecords[i], allRecords[j] = allRecords[j], allRecords[i]
	})

	log.Println("Streaming shuffled records...")

	// Stream shuffled records
	for _, record := range allRecords {
		select {
		case recordChan <- record:
		case <-ctx.Done():
			return
		}
	}
}

type fileData struct {
	name   string
	reader io.ReadCloser
	err    error
}

// prefetchFiles downloads files and sends them to the channel
func (s *FileStreamer) prefetchFiles(ctx context.Context, out chan<- fileData) {
	for _, file := range s.files {
		select {
		case <-ctx.Done():
			return
		default:
		}

		reader, err := s.fetcher.StreamFile(ctx, file.Name)

		data := fileData{
			name:   file.Name,
			reader: reader,
			err:    err,
		}

		select {
		case out <- data:
		case <-ctx.Done():
			if reader != nil {
				reader.Close()
			}
			return
		}
	}
}

// processFile processes a single file, parsing NDJSON and applying jq filter
func (s *FileStreamer) processFile(ctx context.Context, data fileData, out chan<- []byte) {
	defer data.reader.Close()

	fmt.Printf("Processing file: %s\n", data.name)

	scanner := bufio.NewScanner(data.reader)
	// Increase buffer size for large lines
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 10*1024*1024) // 10MB max line size

	lineNum := 0
	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return
		default:
		}

		lineNum++
		line := scanner.Bytes()

		if len(line) == 0 {
			continue
		}

		// Parse JSON
		var obj interface{}
		if err := json.Unmarshal(line, &obj); err != nil {
			log.Printf("Error parsing JSON on line %d in %s: %v", lineNum, data.name, err)
			continue
		}

		// Apply jq select
		selected, err := s.applyJQQuery(s.selectQuery, obj)
		if err != nil {
			log.Printf("Error applying select on line %d in %s: %v", lineNum, data.name, err)
			continue
		}

		// Skip if select returns null/false
		if selected == nil {
			continue
		}

		// Apply jq filter if configured (on selected data)
		if s.filterQuery != nil {
			filterResult, err := s.applyJQQuery(s.filterQuery, selected)
			if err != nil {
				log.Printf("Error applying filter on line %d in %s: %v", lineNum, data.name, err)
				continue
			}
			// Skip if filter returns null/false
			if filterResult == nil || filterResult == false {
				continue
			}
		}

		// Convert back to JSON
		output, err := json.Marshal(selected)
		if err != nil {
			log.Printf("Error marshaling selected result on line %d in %s: %v", lineNum, data.name, err)
			continue
		}

		// Scramble fields if configured
		output, err = s.scrambler.Scramble(output)
		if err != nil {
			log.Printf("Error scrambling fields on line %d in %s: %v", lineNum, data.name, err)
			continue
		}

		// Augment if configured
		output, err = s.augmenter.Augment(output)
		if err != nil {
			log.Printf("Error augmenting fields on line %d in %s: %v", lineNum, data.name, err)
			continue
		}

		select {
		case out <- output:
		case <-ctx.Done():
			return
		}
	}

	if err := scanner.Err(); err != nil {
		log.Printf("Error reading file %s: %v", data.name, err)
	}

	fmt.Printf("Completed file: %s (%d lines)\n", data.name, lineNum)
}

// applyJQQuery applies a jq query to an object
func (s *FileStreamer) applyJQQuery(query *gojq.Query, obj interface{}) (interface{}, error) {
	iter := query.Run(obj)

	v, ok := iter.Next()
	if !ok {
		return nil, nil
	}

	if err, ok := v.(error); ok {
		return nil, err
	}

	// Check for false or null results
	if v == nil || v == false {
		return nil, nil
	}

	return v, nil
}

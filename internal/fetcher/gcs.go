package fetcher

import (
	"context"
	"fmt"
	"io"
	"log"
	"sort"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"
)

// GCSFetcher handles fetching files from Google Cloud Storage
type GCSFetcher struct {
	client *storage.Client
	bucket string
	prefix string
	cache  CacheManager
}

// CacheManager interface for caching operations
type CacheManager interface {
	GetFileListing(bucket, prefix, date string) ([]FileInfo, bool)
	SaveFileListing(bucket, prefix, date string, files []FileInfo) error
	GetFile(bucket, name string) (io.ReadCloser, bool)
	SaveFile(bucket, name string, reader io.ReadCloser) (io.ReadCloser, error)
}

// FileInfo represents metadata about a GCS file
type FileInfo struct {
	Name    string
	Size    int64
	Updated time.Time
}

// NewGCSFetcher creates a new GCS fetcher
func NewGCSFetcher(ctx context.Context, bucket, prefix string, cache CacheManager) (*GCSFetcher, error) {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create storage client: %w", err)
	}

	return &GCSFetcher{
		client: client,
		bucket: bucket,
		prefix: prefix,
		cache:  cache,
	}, nil
}

// Close closes the GCS client
func (f *GCSFetcher) Close() error {
	return f.client.Close()
}

// ListFilesByDate lists files matching the exact date (within 24-hour window)
func (f *GCSFetcher) ListFilesByDate(ctx context.Context, targetDate time.Time) ([]FileInfo, error) {
	dateStr := targetDate.Format("2006-01-02")

	// Try to get from cache first
	if f.cache != nil {
		if files, ok := f.cache.GetFileListing(f.bucket, f.prefix, dateStr); ok {
			return files, nil
		}
	}

	query := &storage.Query{
		Prefix: f.prefix,
	}

	it := f.client.Bucket(f.bucket).Objects(ctx, query)

	var files []FileInfo
	skipped := 0
	scanned := 0

	// Define date range for exact date match
	startOfDay := time.Date(targetDate.Year(), targetDate.Month(), targetDate.Day(), 0, 0, 0, 0, targetDate.Location())
	endOfDay := startOfDay.Add(24 * time.Hour)

	log.Printf("Filtering files with Updated time between %s and %s",
		startOfDay.Format(time.RFC3339), endOfDay.Format(time.RFC3339))

	for {
		attrs, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("error listing objects: %w", err)
		}

		scanned++

		// Skip directories
		if strings.HasSuffix(attrs.Name, "/") {
			continue
		}

		// Only include files updated on the exact date (within the 24-hour window)
		if attrs.Updated.Before(startOfDay) || attrs.Updated.After(endOfDay) || attrs.Updated.Equal(endOfDay) {
			skipped++
			continue
		}

		files = append(files, FileInfo{
			Name:    attrs.Name,
			Size:    attrs.Size,
			Updated: attrs.Updated,
		})
	}

	log.Printf("Scanned %d objects, filtered to %d files matching date %s (skipped %d)",
		scanned, len(files), dateStr, skipped)

	// Sort by updated time descending (newest first within the day)
	sort.Slice(files, func(i, j int) bool {
		return files[i].Updated.After(files[j].Updated)
	})

	log.Printf("Files sorted by updated time descending")

	// Save to cache
	if f.cache != nil {
		if err := f.cache.SaveFileListing(f.bucket, f.prefix, dateStr, files); err != nil {
			log.Printf("Warning: failed to cache file listing: %v", err)
		}
	}

	return files, nil
}

// StreamFile returns a reader for streaming a file from GCS
func (f *GCSFetcher) StreamFile(ctx context.Context, fileName string) (io.ReadCloser, error) {
	// Try to get from cache first
	if f.cache != nil {
		if reader, ok := f.cache.GetFile(f.bucket, fileName); ok {
			return reader, nil
		}
	}

	log.Printf("Downloading file from GCS: gs://%s/%s", f.bucket, fileName)
	obj := f.client.Bucket(f.bucket).Object(fileName)
	reader, err := obj.NewReader(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create reader for %s: %w", fileName, err)
	}

	// Wrap reader to cache while streaming
	if f.cache != nil {
		cachedReader, err := f.cache.SaveFile(f.bucket, fileName, reader)
		if err != nil {
			log.Printf("Warning: failed to setup file caching: %v", err)
			return reader, nil
		}
		return cachedReader, nil
	}

	return reader, nil
}

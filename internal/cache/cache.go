package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/tcornell05/spray/internal/fetcher"
)

// Manager handles caching of GCS data
type Manager struct {
	enabled  bool
	cacheDir string
}

// NewManager creates a new cache manager
func NewManager(enabled bool, cacheDir string) (*Manager, error) {
	if !enabled {
		return &Manager{enabled: false}, nil
	}

	// Expand home directory if needed
	if cacheDir[:2] == "~/" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("failed to get home directory: %w", err)
		}
		cacheDir = filepath.Join(home, cacheDir[2:])
	}

	// Create cache directory if it doesn't exist
	if err := os.MkdirAll(cacheDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create cache directory: %w", err)
	}

	log.Printf("Cache enabled at: %s", cacheDir)

	return &Manager{
		enabled:  true,
		cacheDir: cacheDir,
	}, nil
}

// FileListingCache represents cached file listing metadata
type FileListingCache struct {
	Bucket    string              `json:"bucket"`
	Prefix    string              `json:"prefix"`
	Date      string              `json:"date"`
	Files     []fetcher.FileInfo  `json:"files"`
	CachedAt  time.Time           `json:"cached_at"`
}

// GetFileListingKey generates a cache key for file listings
func (m *Manager) GetFileListingKey(bucket, prefix, date string) string {
	h := sha256.New()
	h.Write([]byte(fmt.Sprintf("%s:%s:%s", bucket, prefix, date)))
	return hex.EncodeToString(h.Sum(nil))
}

// GetFileListing retrieves cached file listing
func (m *Manager) GetFileListing(bucket, prefix, date string) ([]fetcher.FileInfo, bool) {
	if !m.enabled {
		return nil, false
	}

	key := m.GetFileListingKey(bucket, prefix, date)
	cachePath := filepath.Join(m.cacheDir, "listings", key+".json")

	data, err := os.ReadFile(cachePath)
	if err != nil {
		return nil, false
	}

	var cached FileListingCache
	if err := json.Unmarshal(data, &cached); err != nil {
		log.Printf("Failed to unmarshal cached listing: %v", err)
		return nil, false
	}

	// Check if cache is fresh (less than 1 hour old)
	if time.Since(cached.CachedAt) > 1*time.Hour {
		log.Printf("Cache expired for listing (age: %s)", time.Since(cached.CachedAt))
		return nil, false
	}

	log.Printf("Using cached file listing (%d files, cached %s ago)",
		len(cached.Files), time.Since(cached.CachedAt).Round(time.Second))

	return cached.Files, true
}

// SaveFileListing saves file listing to cache
func (m *Manager) SaveFileListing(bucket, prefix, date string, files []fetcher.FileInfo) error {
	if !m.enabled {
		return nil
	}

	key := m.GetFileListingKey(bucket, prefix, date)
	listingDir := filepath.Join(m.cacheDir, "listings")

	if err := os.MkdirAll(listingDir, 0755); err != nil {
		return fmt.Errorf("failed to create listings cache directory: %w", err)
	}

	cachePath := filepath.Join(listingDir, key+".json")

	cached := FileListingCache{
		Bucket:   bucket,
		Prefix:   prefix,
		Date:     date,
		Files:    files,
		CachedAt: time.Now(),
	}

	data, err := json.MarshalIndent(cached, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal file listing: %w", err)
	}

	if err := os.WriteFile(cachePath, data, 0644); err != nil {
		return fmt.Errorf("failed to write cache file: %w", err)
	}

	log.Printf("Saved file listing to cache (%d files)", len(files))

	return nil
}

// GetFileKey generates a cache key for downloaded files
func (m *Manager) GetFileKey(bucket, name string) string {
	h := sha256.New()
	h.Write([]byte(fmt.Sprintf("%s:%s", bucket, name)))
	return hex.EncodeToString(h.Sum(nil))
}

// GetFile retrieves a cached file
func (m *Manager) GetFile(bucket, name string) (io.ReadCloser, bool) {
	if !m.enabled {
		return nil, false
	}

	key := m.GetFileKey(bucket, name)
	cachePath := filepath.Join(m.cacheDir, "files", key[:2], key+".ndjson")

	f, err := os.Open(cachePath)
	if err != nil {
		return nil, false
	}

	log.Printf("Using cached file: %s", name)

	return f, true
}

// SaveFile saves a file to cache while streaming through it
func (m *Manager) SaveFile(bucket, name string, reader io.ReadCloser) (io.ReadCloser, error) {
	if !m.enabled {
		return reader, nil
	}

	key := m.GetFileKey(bucket, name)
	fileDir := filepath.Join(m.cacheDir, "files", key[:2])

	if err := os.MkdirAll(fileDir, 0755); err != nil {
		return reader, fmt.Errorf("failed to create file cache directory: %w", err)
	}

	cachePath := filepath.Join(fileDir, key+".ndjson")

	// Create temp file
	tempPath := cachePath + ".tmp"
	tempFile, err := os.Create(tempPath)
	if err != nil {
		return reader, fmt.Errorf("failed to create temp cache file: %w", err)
	}

	// Create a TeeReader that writes to cache while reading
	teeReader := io.TeeReader(reader, tempFile)

	// Wrap in a custom ReadCloser that finalizes the cache on close
	return &cachingReadCloser{
		reader:    teeReader,
		original:  reader,
		tempFile:  tempFile,
		tempPath:  tempPath,
		cachePath: cachePath,
		name:      name,
	}, nil
}

type cachingReadCloser struct {
	reader    io.Reader
	original  io.ReadCloser
	tempFile  *os.File
	tempPath  string
	cachePath string
	name      string
}

func (c *cachingReadCloser) Read(p []byte) (n int, err error) {
	return c.reader.Read(p)
}

func (c *cachingReadCloser) Close() error {
	// Close the original reader first
	c.original.Close()

	// Close and finalize the temp file
	if err := c.tempFile.Close(); err != nil {
		os.Remove(c.tempPath)
		return err
	}

	// Rename temp file to final cache file
	if err := os.Rename(c.tempPath, c.cachePath); err != nil {
		os.Remove(c.tempPath)
		return err
	}

	log.Printf("Cached file: %s", c.name)

	return nil
}

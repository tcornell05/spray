package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/fatih/color"
	"github.com/tcornell05/spray/internal/cache"
	"github.com/tcornell05/spray/internal/config"
	"github.com/tcornell05/spray/internal/fetcher"
	"github.com/tcornell05/spray/internal/sender"
	"github.com/tcornell05/spray/internal/streamer"
)

func main() {
	cfg := config.Config{}

	flag.StringVar(&cfg.GCSBucket, "bucket", "", "GCS bucket name (required)")
	flag.StringVar(&cfg.GCSPrefix, "prefix", "", "GCS object prefix/path")
	flag.StringVar(&cfg.StartDate, "date", time.Now().Format("2006-01-02"), "Target date (YYYY-MM-DD), will only process files from this exact date")
	flag.StringVar(&cfg.JQSelect, "select", ".", "jq select expression to extract/transform each line")
	flag.StringVar(&cfg.Filter, "filter", "", "jq filter expression - only include records where this evaluates to non-null/true (e.g., '.site.id')")
	flag.StringVar(&cfg.ScrambleFields, "scramble", "", "Comma-separated jq field paths to scramble (e.g., '.id,.publisher.request.id')")
	flag.StringVar(&cfg.ScramblePrefix, "scramble-prefix", "", "Prefix to add to scrambled string values (e.g., 'test_')")
	flag.StringVar(&cfg.ScrambleSuffix, "scramble-suffix", "", "Suffix to add to scrambled string values (e.g., '_spray')")
	flag.StringVar(&cfg.AugmentPath, "augment-path", "", "Path to augment (e.g., '.publisher.request.imp[]' for arrays, '.publisher' for objects)")
	flag.StringVar(&cfg.AugmentJSON, "augment-json", "", "JSON to merge at augment path (e.g., '{\"test\":true}')")
	flag.StringVar(&cfg.EndpointURL, "url", "", "Target endpoint URL (required)")
	flag.IntVar(&cfg.RPS, "rps", 10, "Requests per second")
	flag.StringVar(&cfg.Method, "method", "POST", "HTTP method (GET, POST, PUT, PATCH)")
	flag.StringVar(&cfg.BearerToken, "token", "", "Bearer token for Authorization header")
	flag.StringVar(&cfg.CustomHeaders, "headers", "", "Custom headers in format 'Key1:Value1,Key2:Value2'")
	flag.IntVar(&cfg.PrefetchCount, "prefetch", 2, "Number of files to prefetch")
	flag.BoolVar(&cfg.NoCache, "no-cache", false, "Disable caching of GCS listings and files")
	flag.StringVar(&cfg.CacheDir, "cache-dir", "~/.cache/spray", "Cache directory for GCS data")
	flag.BoolVar(&cfg.Verbose, "verbose", false, "Verbose output")
	flag.BoolVar(&cfg.Pretty, "pretty", false, "Pretty-print JSON responses with colors")
	flag.BoolVar(&cfg.AutoConfirm, "yes", false, "Skip confirmation prompts (auto-confirm)")
	flag.BoolVar(&cfg.Random, "random", false, "Randomly sample requests from files instead of sequential processing")
	flag.Parse()

	if cfg.GCSBucket == "" || cfg.EndpointURL == "" {
		fmt.Println("Error: -bucket and -url flags are required")
		flag.Usage()
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\nShutting down gracefully...")
		cancel()
	}()

	if err := run(ctx, cfg); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config.Config) error {
	log.Println("=== Spray Configuration ===")
	log.Printf("GCS Bucket: gs://%s/%s", cfg.GCSBucket, cfg.GCSPrefix)
	log.Printf("Target Date: %s (exact match only)", cfg.StartDate)
	log.Printf("Target URL: %s", cfg.EndpointURL)
	log.Printf("Method: %s", cfg.Method)
	log.Printf("RPS: %d", cfg.RPS)
	log.Printf("Prefetch: %d files", cfg.PrefetchCount)
	log.Printf("Select: %s", cfg.JQSelect)
	if cfg.Filter != "" {
		log.Printf("Filter: %s", cfg.Filter)
	}
	if cfg.Random {
		log.Printf("Sampling: random")
	} else {
		log.Printf("Sampling: sequential")
	}
	if cfg.NoCache {
		log.Printf("Cache: disabled")
	} else {
		log.Printf("Cache: enabled (%s)", cfg.CacheDir)
	}
	if cfg.BearerToken != "" {
		log.Printf("Auth: Bearer token configured")
	}
	if cfg.CustomHeaders != "" {
		log.Printf("Custom Headers: %s", cfg.CustomHeaders)
	}
	log.Println("===========================")

	// Initialize cache
	cacheManager, err := cache.NewManager(!cfg.NoCache, cfg.CacheDir)
	if err != nil {
		return fmt.Errorf("failed to initialize cache: %w", err)
	}

	// Initialize GCS fetcher
	log.Println("Initializing GCS client...")
	gcsClient, err := fetcher.NewGCSFetcher(ctx, cfg.GCSBucket, cfg.GCSPrefix, cacheManager)
	if err != nil {
		return fmt.Errorf("failed to create GCS fetcher: %w", err)
	}
	defer gcsClient.Close()
	log.Println("GCS client initialized successfully")

	// Parse start date
	startDate, err := time.Parse("2006-01-02", cfg.StartDate)
	if err != nil {
		return fmt.Errorf("invalid date format: %w", err)
	}

	// List files matching exact date
	log.Printf("Listing files in gs://%s/%s matching date %s...", cfg.GCSBucket, cfg.GCSPrefix, cfg.StartDate)
	files, err := gcsClient.ListFilesByDate(ctx, startDate)
	if err != nil {
		return fmt.Errorf("failed to list GCS files: %w", err)
	}

	if len(files) == 0 {
		return fmt.Errorf("no files found in gs://%s/%s from date %s", cfg.GCSBucket, cfg.GCSPrefix, cfg.StartDate)
	}

	log.Printf("Found %d files to process", len(files))

	// Show file list preview
	log.Println("\nFiles to process (showing first 10 and last 10):")
	totalSize := int64(0)
	for i, file := range files {
		totalSize += file.Size
		if i < 10 || i >= len(files)-10 {
			log.Printf("  [%d] %s\n      Updated: %s, Size: %.2f MB",
				i+1, file.Name, file.Updated.Format(time.RFC3339), float64(file.Size)/(1024*1024))
		} else if i == 10 {
			log.Printf("  ... (%d more files) ...", len(files)-20)
		}
	}
	log.Printf("\nTotal data size: %.2f GB across %d files\n", float64(totalSize)/(1024*1024*1024), len(files))

	// Confirmation prompt
	if !promptConfirm(cfg.AutoConfirm, "Continue with these files?") {
		log.Println("Aborted by user")
		return nil
	}

	// Initialize streamer and get sample records
	log.Printf("Initializing file streamer with prefetch=%d...", cfg.PrefetchCount)
	if cfg.ScrambleFields != "" {
		log.Printf("Field scrambling enabled: %s", cfg.ScrambleFields)
		if cfg.ScramblePrefix != "" {
			log.Printf("Scramble prefix: %s", cfg.ScramblePrefix)
		}
		if cfg.ScrambleSuffix != "" {
			log.Printf("Scramble suffix: %s", cfg.ScrambleSuffix)
		}
	}
	if cfg.AugmentPath != "" && cfg.AugmentJSON != "" {
		log.Printf("Augmentation enabled at path: %s", cfg.AugmentPath)
	}
	fileStreamer := streamer.NewFileStreamer(gcsClient, files, cfg.PrefetchCount, cfg.JQSelect, cfg.Filter, cfg.ScrambleFields, cfg.ScramblePrefix, cfg.ScrambleSuffix, cfg.AugmentPath, cfg.AugmentJSON, cfg.Random)

	// Get sample records
	log.Println("\nFetching sample records from first file...")
	samples, err := fileStreamer.GetSamples(ctx, 3)
	if err != nil {
		return fmt.Errorf("failed to get samples: %w", err)
	}

	if len(samples) == 0 {
		return fmt.Errorf("no records found in files (check your filter)")
	}

	log.Printf("\nSample records that will be sent (showing %d):\n", len(samples))
	for i, sample := range samples {
		if cfg.Pretty {
			formatted := prettyFormatJSON(sample)
			log.Printf("--- Sample %d ---\n%s\n", i+1, formatted)
		} else {
			log.Printf("--- Sample %d ---\n%s\n", i+1, string(sample))
		}
	}

	// Confirmation prompt
	log.Printf("\nThese requests will be sent to: %s %s\n", cfg.Method, cfg.EndpointURL)
	if !promptConfirm(cfg.AutoConfirm, "Start sending requests?") {
		log.Println("Aborted by user")
		return nil
	}

	// Initialize HTTP sender with rate limiting
	log.Println("\nInitializing HTTP sender...")
	httpSender := sender.NewHTTPSender(cfg)

	// Start streaming and sending
	metrics := sender.NewMetrics()

	log.Printf("Starting to send requests at %d RPS to %s", cfg.RPS, cfg.EndpointURL)
	log.Println("Press Ctrl+C to stop gracefully\n")

	recordChan := fileStreamer.Stream(ctx)

	if err := httpSender.Send(ctx, recordChan, metrics); err != nil {
		return fmt.Errorf("send error: %w", err)
	}

	// Print final metrics
	log.Println("All files processed")
	metrics.PrintSummary()

	return nil
}

func promptConfirm(autoConfirm bool, message string) bool {
	if autoConfirm {
		return true
	}

	reader := bufio.NewReader(os.Stdin)
	fmt.Printf("\n%s [y/N]: ", message)

	response, err := reader.ReadString('\n')
	if err != nil {
		return false
	}

	response = strings.TrimSpace(strings.ToLower(response))
	return response == "y" || response == "yes"
}

// prettyFormatJSON formats JSON with indentation and colors
func prettyFormatJSON(data []byte) string {
	var obj interface{}
	if err := json.Unmarshal(data, &obj); err != nil {
		// Not valid JSON, return as-is
		return string(data)
	}

	// Pretty-print with indentation
	prettyJSON, err := json.MarshalIndent(obj, "", "  ")
	if err != nil {
		return string(data)
	}

	// Add colors
	return colorizeJSON(string(prettyJSON))
}

// colorizeJSON adds ANSI color codes to JSON
func colorizeJSON(jsonStr string) string {
	// Define colors
	keyColor := color.New(color.FgCyan).SprintFunc()
	stringColor := color.New(color.FgGreen).SprintFunc()
	numberColor := color.New(color.FgYellow).SprintFunc()
	boolColor := color.New(color.FgMagenta).SprintFunc()
	nullColor := color.New(color.FgRed).SprintFunc()

	// Simple colorization by scanning through the string
	result := strings.Builder{}
	inString := false
	inKey := false
	isEscaped := false
	currentToken := strings.Builder{}

	for i := 0; i < len(jsonStr); i++ {
		ch := jsonStr[i]

		switch {
		case ch == '\\' && inString:
			isEscaped = !isEscaped
			currentToken.WriteByte(ch)
		case ch == '"' && !isEscaped:
			if inString {
				// End of string
				currentToken.WriteByte(ch)
				tokenStr := currentToken.String()
				if inKey {
					result.WriteString(keyColor(tokenStr))
					inKey = false
				} else {
					result.WriteString(stringColor(tokenStr))
				}
				currentToken.Reset()
				inString = false
			} else {
				// Start of string - check if it's a key
				inString = true
				currentToken.WriteByte(ch)
				// Look ahead to see if this is a key (followed by :)
				j := i + 1
				for j < len(jsonStr) && jsonStr[j] != '"' {
					j++
				}
				if j < len(jsonStr) {
					j++ // Skip closing quote
					for j < len(jsonStr) && (jsonStr[j] == ' ' || jsonStr[j] == '\t' || jsonStr[j] == '\n') {
						j++
					}
					if j < len(jsonStr) && jsonStr[j] == ':' {
						inKey = true
					}
				}
			}
			isEscaped = false
		case inString:
			currentToken.WriteByte(ch)
			isEscaped = false
		case ch >= '0' && ch <= '9' || ch == '-' || ch == '.':
			// Number
			currentToken.WriteByte(ch)
		case ch == 't' || ch == 'f':
			// Boolean
			if ch == 't' {
				result.WriteString(boolColor("true"))
				i += 3 // Skip 'rue'
			} else {
				result.WriteString(boolColor("false"))
				i += 4 // Skip 'alse'
			}
			if currentToken.Len() > 0 {
				result.WriteString(numberColor(currentToken.String()))
				currentToken.Reset()
			}
		case ch == 'n':
			// null
			result.WriteString(nullColor("null"))
			i += 3 // Skip 'ull'
			if currentToken.Len() > 0 {
				result.WriteString(numberColor(currentToken.String()))
				currentToken.Reset()
			}
		default:
			// Flush any pending number token
			if currentToken.Len() > 0 {
				result.WriteString(numberColor(currentToken.String()))
				currentToken.Reset()
			}
			result.WriteByte(ch)
		}
	}

	// Flush any remaining token
	if currentToken.Len() > 0 {
		result.WriteString(numberColor(currentToken.String()))
	}

	return result.String()
}

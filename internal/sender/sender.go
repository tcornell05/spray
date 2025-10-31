package sender

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/fatih/color"
	"github.com/tcornell05/spray/internal/config"
	"golang.org/x/time/rate"
)

// HTTPSender sends HTTP requests with rate limiting
type HTTPSender struct {
	client      *http.Client
	config      config.Config
	limiter     *rate.Limiter
	headers     map[string]string
}

// NewHTTPSender creates a new HTTP sender
func NewHTTPSender(cfg config.Config) *HTTPSender {
	// Parse custom headers
	headers := make(map[string]string)
	if cfg.CustomHeaders != "" {
		pairs := strings.Split(cfg.CustomHeaders, ",")
		for _, pair := range pairs {
			parts := strings.SplitN(pair, ":", 2)
			if len(parts) == 2 {
				headers[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
			}
		}
	}

	// Add bearer token if provided
	if cfg.BearerToken != "" {
		headers["Authorization"] = "Bearer " + cfg.BearerToken
	}

	// Create rate limiter
	limiter := rate.NewLimiter(rate.Limit(cfg.RPS), 1)

	return &HTTPSender{
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
		config:  cfg,
		limiter: limiter,
		headers: headers,
	}
}

// Send sends records as HTTP requests with rate limiting
func (s *HTTPSender) Send(ctx context.Context, records <-chan []byte, metrics *Metrics) error {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case record, ok := <-records:
			if !ok {
				// Channel closed, all records processed
				return nil
			}

			// Wait for rate limiter
			if err := s.limiter.Wait(ctx); err != nil {
				return err
			}

			// Send request
			start := time.Now()
			err := s.sendRequest(ctx, record)
			duration := time.Since(start)

			metrics.Record(err == nil, duration)

			if s.config.Verbose {
				if err != nil {
					fmt.Printf("[-] Request failed: %v (%.2fs)\n", err, duration.Seconds())
				} else {
					fmt.Printf("[+] Request succeeded (%.2fs)\n", duration.Seconds())
				}
			}

		case <-ticker.C:
			// Print progress every second
			if !s.config.Verbose {
				metrics.PrintProgress()
			}
		}
	}
}

// sendRequest sends a single HTTP request
func (s *HTTPSender) sendRequest(ctx context.Context, payload []byte) error {
	// Log request payload in verbose mode
	if s.config.Verbose {
		if s.config.Pretty {
			formattedPayload := s.prettyPrintJSON(payload, 0)
			log.Printf("Request:\n%s", formattedPayload)
		} else {
			log.Printf("Request: %s", string(payload))
		}
	}

	req, err := http.NewRequestWithContext(ctx, s.config.Method, s.config.EndpointURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	// Set content type
	req.Header.Set("Content-Type", "application/json")

	// Set custom headers
	for key, value := range s.headers {
		req.Header.Set(key, value)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	// Read response body
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read response body: %w", err)
	}

	// Log response
	if s.config.Pretty {
		// Pretty-print JSON with colors
		formattedBody := s.prettyPrintJSON(respBody, resp.StatusCode)
		log.Printf("Response [%d]:\n%s", resp.StatusCode, formattedBody)
	} else if s.config.Verbose {
		log.Printf("Response [%d]: %s", resp.StatusCode, string(respBody))
	} else {
		// In non-verbose mode, just log status and truncated body
		bodyPreview := string(respBody)
		if len(bodyPreview) > 200 {
			bodyPreview = bodyPreview[:200] + "..."
		}
		log.Printf("Response [%d]: %s", resp.StatusCode, bodyPreview)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected status code: %d, body: %s", resp.StatusCode, string(respBody))
	}

	return nil
}

// prettyPrintJSON formats JSON with indentation and colors
func (s *HTTPSender) prettyPrintJSON(data []byte, statusCode int) string {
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
	return s.colorizeJSON(string(prettyJSON), statusCode)
}

// colorizeJSON adds ANSI color codes to JSON
func (s *HTTPSender) colorizeJSON(jsonStr string, statusCode int) string {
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

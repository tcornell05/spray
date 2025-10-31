package scrambler

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// Scrambler handles field scrambling/anonymization
type Scrambler struct {
	fields []string
	prefix string
	suffix string
}

// NewScrambler creates a new scrambler
func NewScrambler(fieldPaths string, prefix string, suffix string) *Scrambler {
	if fieldPaths == "" {
		return &Scrambler{fields: nil}
	}

	fields := strings.Split(fieldPaths, ",")
	for i, field := range fields {
		fields[i] = strings.TrimSpace(field)
	}

	return &Scrambler{
		fields: fields,
		prefix: prefix,
		suffix: suffix,
	}
}

// Scramble scrambles specified fields in a JSON object
func (s *Scrambler) Scramble(data []byte) ([]byte, error) {
	if s.fields == nil || len(s.fields) == 0 {
		return data, nil
	}

	var obj interface{}
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, fmt.Errorf("failed to unmarshal for scrambling: %w", err)
	}

	// Scramble each field
	for _, fieldPath := range s.fields {
		obj = s.scrambleField(obj, fieldPath)
	}

	// Marshal back to JSON
	result, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal scrambled data: %w", err)
	}

	return result, nil
}

// scrambleField scrambles a field at the given jq-style path
func (s *Scrambler) scrambleField(obj interface{}, path string) interface{} {
	// Remove leading dot if present
	path = strings.TrimPrefix(path, ".")

	if path == "" {
		// Scramble the entire value
		return s.generateScrambledValue(obj)
	}

	// Parse path into segments, handling array wildcards []
	parts := s.parsePath(path)
	if len(parts) == 0 {
		return obj
	}

	// Navigate to parent and update the target field
	return s.updateField(obj, parts, 0)
}

// pathSegment represents a part of a path
type pathSegment struct {
	key      string
	isArray  bool // true if this segment has [] wildcard
}

// parsePath parses a path like "publisher.imp[].id" into segments
func (s *Scrambler) parsePath(path string) []pathSegment {
	var segments []pathSegment
	parts := strings.Split(path, ".")

	for _, part := range parts {
		if strings.HasSuffix(part, "[]") {
			// Array wildcard syntax: "imp[]" -> key="imp", isArray=true
			segments = append(segments, pathSegment{
				key:     strings.TrimSuffix(part, "[]"),
				isArray: true,
			})
		} else {
			segments = append(segments, pathSegment{
				key:     part,
				isArray: false,
			})
		}
	}

	return segments
}

// updateField recursively navigates and updates the field
func (s *Scrambler) updateField(obj interface{}, parts []pathSegment, index int) interface{} {
	if index >= len(parts) {
		return obj
	}

	segment := parts[index]

	switch v := obj.(type) {
	case map[string]interface{}:
		if segment.isArray {
			// This segment expects an array at this key
			if child, exists := v[segment.key]; exists {
				if arr, ok := child.([]interface{}); ok {
					// Process array with wildcard
					if index == len(parts)-1 {
						// Last segment with []: scramble all array elements
						for i := range arr {
							arr[i] = s.generateScrambledValue(arr[i])
						}
						v[segment.key] = arr
					} else {
						// More segments after []: recurse into each array element
						for i, item := range arr {
							arr[i] = s.updateField(item, parts, index+1)
						}
						v[segment.key] = arr
					}
				}
			}
		} else {
			// Regular object field
			if index == len(parts)-1 {
				// Last part - scramble this field
				if _, exists := v[segment.key]; exists {
					v[segment.key] = s.generateScrambledValue(v[segment.key])
				}
			} else {
				// Recurse deeper
				if child, exists := v[segment.key]; exists {
					v[segment.key] = s.updateField(child, parts, index+1)
				}
			}
		}
		return v
	case []interface{}:
		// We're already in an array, apply operation to all elements
		for i, item := range v {
			v[i] = s.updateField(item, parts, index)
		}
		return v
	default:
		return obj
	}
}

// generateScrambledValue generates a scrambled value based on the original type
func (s *Scrambler) generateScrambledValue(original interface{}) interface{} {
	switch original.(type) {
	case string:
		// Generate UUID for strings with optional prefix/suffix
		uuidStr := uuid.New().String()
		return s.prefix + uuidStr + s.suffix
	case float64:
		// Generate random-ish number for numbers (based on UUID)
		id := uuid.New()
		// Use first 8 bytes as a number
		var num uint64
		for i := 0; i < 8; i++ {
			num = num<<8 | uint64(id[i])
		}
		return float64(num % 1000000000) // Keep it reasonably sized
	case int:
		id := uuid.New()
		var num uint64
		for i := 0; i < 8; i++ {
			num = num<<8 | uint64(id[i])
		}
		return int(num % 1000000000)
	case bool:
		// Keep booleans as-is
		return original
	case nil:
		return nil
	default:
		// For complex types, generate a UUID string with prefix/suffix
		uuidStr := uuid.New().String()
		return s.prefix + uuidStr + s.suffix
	}
}

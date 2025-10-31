package augmenter

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Augmenter handles adding/merging JSON at specific paths
type Augmenter struct {
	path        string
	augmentData map[string]interface{}
}

// NewAugmenter creates a new augmenter
func NewAugmenter(path string, augmentJSON string) (*Augmenter, error) {
	if path == "" || augmentJSON == "" {
		return &Augmenter{}, nil
	}

	// Parse the augment JSON
	var data map[string]interface{}
	if err := json.Unmarshal([]byte(augmentJSON), &data); err != nil {
		return nil, fmt.Errorf("invalid augment JSON: %w", err)
	}

	return &Augmenter{
		path:        path,
		augmentData: data,
	}, nil
}

// Augment adds/merges JSON at the specified path
func (a *Augmenter) Augment(data []byte) ([]byte, error) {
	if a.path == "" || a.augmentData == nil {
		return data, nil
	}

	var obj interface{}
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, fmt.Errorf("failed to unmarshal for augmentation: %w", err)
	}

	// Apply augmentation
	obj = a.augmentAtPath(obj, a.path)

	// Marshal back to JSON
	result, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal augmented data: %w", err)
	}

	return result, nil
}

// augmentAtPath augments at the given path
func (a *Augmenter) augmentAtPath(obj interface{}, path string) interface{} {
	// Remove leading dot if present
	path = strings.TrimPrefix(path, ".")

	if path == "" {
		// Augment at root level
		return a.mergeObjects(obj, a.augmentData)
	}

	// Parse path into segments
	segments := a.parsePath(path)
	if len(segments) == 0 {
		return obj
	}

	return a.navigateAndAugment(obj, segments, 0)
}

// pathSegment represents a part of a path
type pathSegment struct {
	key     string
	isArray bool
}

// parsePath parses a path like "publisher.imp[]" into segments
func (a *Augmenter) parsePath(path string) []pathSegment {
	var segments []pathSegment
	parts := strings.Split(path, ".")

	for _, part := range parts {
		if strings.HasSuffix(part, "[]") {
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

// navigateAndAugment recursively navigates to the path and augments
func (a *Augmenter) navigateAndAugment(obj interface{}, segments []pathSegment, index int) interface{} {
	if index >= len(segments) {
		return obj
	}

	segment := segments[index]

	switch v := obj.(type) {
	case map[string]interface{}:
		if segment.isArray {
			// Expect an array at this key
			if child, exists := v[segment.key]; exists {
				if arr, ok := child.([]interface{}); ok {
					if index == len(segments)-1 {
						// Last segment with []: augment all array elements
						for i := range arr {
							arr[i] = a.mergeObjects(arr[i], a.augmentData)
						}
						v[segment.key] = arr
					} else {
						// More segments after []: recurse into each array element
						for i, item := range arr {
							arr[i] = a.navigateAndAugment(item, segments, index+1)
						}
						v[segment.key] = arr
					}
				}
			}
		} else {
			// Regular object field
			if index == len(segments)-1 {
				// Last segment: augment this object
				if child, exists := v[segment.key]; exists {
					v[segment.key] = a.mergeObjects(child, a.augmentData)
				}
			} else {
				// Recurse deeper
				if child, exists := v[segment.key]; exists {
					v[segment.key] = a.navigateAndAugment(child, segments, index+1)
				}
			}
		}
		return v
	case []interface{}:
		// Already in an array, apply to all elements
		for i, item := range v {
			v[i] = a.navigateAndAugment(item, segments, index)
		}
		return v
	default:
		return obj
	}
}

// mergeObjects merges augment data into the target object
func (a *Augmenter) mergeObjects(target interface{}, augment map[string]interface{}) interface{} {
	targetMap, ok := target.(map[string]interface{})
	if !ok {
		// If target is not an object, return it as-is
		return target
	}

	// Merge augment data into target
	for key, value := range augment {
		targetMap[key] = value
	}

	return targetMap
}

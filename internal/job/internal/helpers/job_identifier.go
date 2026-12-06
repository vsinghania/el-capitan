// Package helpers contains reusable functions private to the job capability.
package helpers

// ValidDurableIdentifier reports whether a durable identifier has a supported shape.
func ValidDurableIdentifier(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, character := range value {
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' {
			continue
		}
		if character >= '0' && character <= '9' || character == '_' || character == '-' {
			continue
		}
		return false
	}
	return true
}

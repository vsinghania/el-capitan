// Package displayname owns the human-readable names of logical task and
// workflow definitions. A display name is presentation metadata and never
// identifies a definition.
package displayname

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxCharacters counts Unicode code points after normalization.
const MaxCharacters = 128

var ErrInvalid = errors.New("display name must contain 1 to 128 characters without control characters")

// Change sets or clears a display name. The zero value keeps the current one.
// Set is the only way to obtain a name, so every supplied name is normalized.
type Change struct {
	supplied bool
	name     string
}

// Set trims surrounding Unicode whitespace and validates the remaining text.
func Set(name string) (Change, error) {
	if !utf8.ValidString(name) {
		return Change{}, ErrInvalid
	}
	name = strings.TrimSpace(name)
	if name == "" || utf8.RuneCountInString(name) > MaxCharacters || strings.ContainsFunc(name, unicode.IsControl) {
		return Change{}, ErrInvalid
	}
	return Change{supplied: true, name: name}, nil
}

func Clear() Change {
	return Change{supplied: true}
}

// FromMember reads an optional member of a decoded JSON object. A null clears
// the name and an absent member keeps it.
func FromMember(object map[string]any, member string) (Change, error) {
	value, supplied := object[member]
	if !supplied {
		return Change{}, nil
	}
	switch value := value.(type) {
	case nil:
		return Clear(), nil
	case string:
		return Set(value)
	default:
		return Change{}, ErrInvalid
	}
}

func (change Change) Supplied() bool {
	return change.supplied
}

// Name is empty when the change clears or keeps the display name.
func (change Change) Name() string {
	return change.name
}

// ExtendFingerprint adds a supplied change to a registration fingerprint. An
// omitted one returns the fingerprint as it is, so that registrations from
// before display names still replay.
func (change Change) ExtendFingerprint(fingerprint string) (string, error) {
	if !change.supplied {
		return fingerprint, nil
	}
	var name *string
	if change.name != "" {
		name = &change.name
	}
	encoded, err := json.Marshal([]any{fingerprint, name})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

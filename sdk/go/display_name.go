package elcapitan

import "encoding/json"

// DisplayNameChange sets or clears the human-readable name of a logical task or
// workflow definition. The zero value keeps the current name.
type DisplayNameChange struct {
	supplied bool
	name     *string
}

// SetDisplayName changes the display name. The engine trims surrounding
// whitespace and accepts 1 to 128 Unicode characters without control characters.
func SetDisplayName(name string) DisplayNameChange {
	return DisplayNameChange{supplied: true, name: &name}
}

// ClearDisplayName removes the display name.
func ClearDisplayName() DisplayNameChange {
	return DisplayNameChange{supplied: true}
}

// MarshalJSON encodes the name as a string, or as null when cleared.
func (change DisplayNameChange) MarshalJSON() ([]byte, error) {
	return json.Marshal(change.name)
}

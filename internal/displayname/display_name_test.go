package displayname_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/vsinghania/el-capitan/internal/displayname"
)

func TestSetNormalizesAndLimitsNames(t *testing.T) {
	for input, want := range map[string]string{
		"Resize image":                       "Resize image",
		" \t\u00a0\u3000Größe ändern 🚀\n ":   "Größe ändern 🚀",
		"two  inner spaces":                  "two  inner spaces",
		" " + strings.Repeat("🚀", 128) + " ": strings.Repeat("🚀", 128),
		"👩\u200d💻 Review":                    "👩\u200d💻 Review",
	} {
		change, err := displayname.Set(input)
		if err != nil || !change.Supplied() || change.Name() != want {
			t.Errorf("Set(%q) = %q, %v", input, change.Name(), err)
		}
	}
	for _, input := range []string{
		"", " \t\u2003", strings.Repeat("é", 129), "two\nlines", "nul\x00", "delete\x7f", "next\u0085line", "invalid\xff",
	} {
		if change, err := displayname.Set(input); !errors.Is(err, displayname.ErrInvalid) || change != (displayname.Change{}) {
			t.Errorf("Set(%q) was accepted: %+v, %v", input, change, err)
		}
	}
}

func TestFromMemberDistinguishesAbsentNullAndText(t *testing.T) {
	for _, test := range []struct {
		object   map[string]any
		supplied bool
		name     string
	}{
		{map[string]any{}, false, ""},
		{map[string]any{"display_name": nil}, true, ""},
		{map[string]any{"display_name": " Label "}, true, "Label"},
	} {
		change, err := displayname.FromMember(test.object, "display_name")
		if err != nil || change.Supplied() != test.supplied || change.Name() != test.name {
			t.Errorf("FromMember(%v) = %+v, %v", test.object, change, err)
		}
	}
	for _, value := range []any{"", 1.0, true, []any{}, map[string]any{}} {
		if _, err := displayname.FromMember(map[string]any{"display_name": value}, "display_name"); !errors.Is(err, displayname.ErrInvalid) {
			t.Errorf("accepted %#v: %v", value, err)
		}
	}
}

func TestExtendFingerprintAddsOnlySuppliedChanges(t *testing.T) {
	const original = "registration"
	extend := func(change displayname.Change) string {
		t.Helper()
		fingerprint, err := change.ExtendFingerprint(original)
		if err != nil {
			t.Fatal(err)
		}
		return fingerprint
	}
	set := func(name string) displayname.Change {
		t.Helper()
		change, err := displayname.Set(name)
		if err != nil {
			t.Fatal(err)
		}
		return change
	}
	if got := extend(displayname.Change{}); got != original {
		t.Fatalf("an omitted name changed the fingerprint to %q", got)
	}
	if extend(set("Label")) != extend(set("  Label ")) {
		t.Fatal("equal normalized names have different fingerprints")
	}
	distinct := map[string]bool{
		original: true, extend(displayname.Clear()): true, extend(set("Label")): true, extend(set("Other")): true, extend(set("null")): true,
	}
	if len(distinct) != 5 {
		t.Fatalf("different changes share a fingerprint: %v", distinct)
	}
}

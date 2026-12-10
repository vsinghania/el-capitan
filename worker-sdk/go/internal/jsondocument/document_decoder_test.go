package jsondocument_test

import (
	"bytes"
	"testing"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/jsondocument"
)

func TestCanonicalRequestIdentity(t *testing.T) {
	left, err := jsondocument.Canonicalize([]byte(`{ "b": [2,1], "a": 9223372036854775807 }`))
	if err != nil {
		t.Fatal(err)
	}
	right, err := jsondocument.Canonicalize([]byte(`{"a":9223372036854775807,"b":[2,1]}`))
	if err != nil || !bytes.Equal(left, right) {
		t.Fatal("object order or whitespace changed identity")
	}

	for _, raw := range []string{
		`{"a":9223372036854775807,"b":[1,2]}`,
		`{"a":9223372036854775807.0,"b":[2,1]}`,
	} {
		other, err := jsondocument.Canonicalize([]byte(raw))
		if err != nil || bytes.Equal(left, other) {
			t.Fatal("array order or numeric token differences were erased")
		}
	}

	for _, raw := range [][]byte{
		[]byte(`{"a":1,"a":2}`),
		[]byte(`{} []`),
		{'"', 0xff, '"'},
	} {
		if _, err := jsondocument.Canonicalize(raw); err == nil {
			t.Fatal("ambiguous or invalid JSON was accepted")
		}
	}
}

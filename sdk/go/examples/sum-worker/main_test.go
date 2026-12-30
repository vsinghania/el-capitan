package main

import (
	"testing"

	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestSumValidatesExactIntegersAndOverflow(t *testing.T) {
	for _, test := range []struct {
		name  string
		input string
		want  string
	}{
		{"quickstart", `{"numbers":[1,2,3]}`, `{"sum":6}`},
		{"integer JSON forms", `{"numbers":[1.0,2e1]}`, `{"sum":21}`},
		{"exact range", `{"numbers":[9223372036854775807,1,-1]}`, `{"sum":9223372036854775807}`},
		{"overflow", `{"numbers":[9223372036854775807,1]}`, ""},
		{"fraction", `{"numbers":[1.5]}`, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := sumHandler{}.Execute(t.Context(), elcapitan.Task{Input: []byte(test.input)})
			if test.want == "" {
				if err == nil {
					t.Fatalf("expected an error, got %s", result.Output)
				}
				return
			}
			if err != nil || string(result.Output) != test.want {
				t.Fatalf("sum returned %s, %v, want %s", result.Output, err, test.want)
			}
		})
	}
}

func TestSumV2HandlerUsesItsOwnInputContract(t *testing.T) {
	result, err := sumV2Handler{}.Execute(t.Context(), elcapitan.Task{Input: []byte(`{"values":[1,2,3]}`)})
	if err != nil || string(result.Output) != `{"sum":6}` {
		t.Fatalf("v2 sum returned %s, %v", result.Output, err)
	}
	if _, err := (sumV2Handler{}).Execute(t.Context(), elcapitan.Task{Input: []byte(`{"numbers":[1,2,3]}`)}); err == nil {
		t.Fatal("v2 handler accepted the v1 input field")
	}
}

package elcapitan

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
)

// countingHandler has a pointer receiver, so its state shows which instance ran.
type countingHandler struct {
	metadata      HandlerMetadata
	metadataReads int
	executions    int
}

func (handler *countingHandler) Metadata() HandlerMetadata {
	handler.metadataReads++
	return handler.metadata
}

func (handler *countingHandler) Execute(context.Context, Task) (HandlerResult, error) {
	handler.executions++
	return Success(json.RawMessage("null")), nil
}

func newCountingHandler(scope DefinitionScope, name string, version int64) *countingHandler {
	return &countingHandler{metadata: HandlerMetadata{Definition: DefinitionReference{Scope: scope, Name: name, Version: version}}}
}

func newWorkerWithHandlers(handlers ...TaskHandler) (*Worker, error) {
	return NewWorker(WorkerOptions{
		ServiceURL: "http://127.0.0.1",
		APIKey:     "test-key",
		BrokerURL:  "amqp://127.0.0.1",
		WorkerID:   "worker",
		Handlers:   handlers,
	})
}

func TestWorkerRunsTheRegisteredInstanceOfEachExactDefinition(t *testing.T) {
	second := newCountingHandler("", "test.versioned", 2)
	first := newCountingHandler("", "test.versioned", 1)
	global := newCountingHandler(GlobalScope, "test.versioned", 1)
	worker, err := newWorkerWithHandlers(second, first, global)
	if err != nil {
		t.Fatal(err)
	}

	// Metadata is a snapshot from construction.
	second.metadata.Definition.Name = "test.changed"
	want := []DefinitionReference{
		{Scope: GlobalScope, Name: "test.versioned", Version: 1},
		{Scope: TenantScope, Name: "test.versioned", Version: 1},
		{Scope: TenantScope, Name: "test.versioned", Version: 2},
	}
	if !slices.Equal(worker.registry.references, want) {
		t.Fatalf("got references %+v, want %+v", worker.registry.references, want)
	}
	for index, handler := range []*countingHandler{global, first, second} {
		for range index + 1 {
			if _, err := invokeHandler(t.Context(), worker.registry.handlers[want[index]].handler, Task{}); err != nil {
				t.Fatal(err)
			}
		}
		if handler.metadataReads != 1 || handler.executions != index+1 {
			t.Errorf("handler %d had %d metadata reads and %d executions", index, handler.metadataReads, handler.executions)
		}
	}
}

func TestWorkerRejectsInvalidHandlers(t *testing.T) {
	valid := newCountingHandler("", "test.valid", 1)
	badHash := newCountingHandler("", "test.hash", 1)
	badHash.metadata.ExpectedContentHash = "not-hex"
	var nilPointer *countingHandler
	tooMany := make([]TaskHandler, 0, protocol.MaxWorkerTaskTypes+1)
	for version := range int64(protocol.MaxWorkerTaskTypes + 1) {
		tooMany = append(tooMany, newCountingHandler("", "test.many", version+1))
	}
	for _, test := range []struct {
		name     string
		handlers []TaskHandler
		want     string
	}{
		{"no handlers", nil, "between 1 and 32"},
		{"too many handlers", tooMany, "between 1 and 32"},
		{"nil interface", []TaskHandler{valid, nil}, "non-nil"},
		{"nil pointer", []TaskHandler{valid, nilPointer}, "non-nil"},
		{"empty reference", []TaskHandler{&countingHandler{}}, "valid exact definition reference"},
		{"zero version", []TaskHandler{newCountingHandler("", "test.zero", 0)}, "valid exact definition reference"},
		{"unknown scope", []TaskHandler{newCountingHandler("other", "test.scope", 1)}, "valid exact definition reference"},
		{"invalid hash", []TaskHandler{badHash}, "content hash"},
		{"omitted and explicit tenant scope", []TaskHandler{valid, newCountingHandler(TenantScope, "test.valid", 1)}, "duplicate"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := newWorkerWithHandlers(test.handlers...); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got error %v, want %q", err, test.want)
			}
		})
	}
}

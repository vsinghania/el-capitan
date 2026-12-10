package workflow

import "github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"

func fromWireReference(reference protocol.DefinitionReference) DefinitionReference {
	return DefinitionReference{Scope: DefinitionScope(reference.Scope), Name: reference.Name, Version: reference.Version}
}

func definitionReferenceWire(reference DefinitionReference) protocol.DefinitionReference {
	return protocol.DefinitionReference{Scope: string(reference.Scope), Name: reference.Name, Version: reference.Version}
}

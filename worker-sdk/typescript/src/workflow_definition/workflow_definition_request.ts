import { WireJson } from '../protocol/wire_json.js';
import { PublicRequestFields as Request } from '../transport/public_request.js';

const MAX_DEFINITION_DOCUMENT_BYTES = 64 << 10;

export class WorkflowDefinitionRequest {
  static encodeNodes(definition: Record<string, unknown>): void {
    if (!Array.isArray(definition.nodes)) {
      return;
    }
    const nodes = [];
    for (const value of WireJson.arrayValues(definition.nodes)) {
      const node = Request.fields(value, 'key', 'kind', 'definition', 'depends_on', 'input', 'execution_policy');
      if (Object.hasOwn(node, 'definition')) {
        node.definition = Request.definitionReference(node.definition);
      }
      nodes.push(node);
    }
    definition.nodes = nodes;
  }

  static checkDocuments(definition: Record<string, unknown>): void {
    for (const name of ['input_schema', 'output_schema', 'output']) {
      if (Object.hasOwn(definition, name)) {
        Request.checkJsonSize(definition[name], MAX_DEFINITION_DOCUMENT_BYTES);
      }
    }
  }
}

import type { WireModels } from './http-models.gen.js';

export interface WireReference<Model extends keyof WireModels = keyof WireModels> {
  readonly $ref: `#/components/schemas/${Model}`;
}

export interface ContractSchema {
  readonly $ref?: string;
  readonly type?: string | readonly string[];
  readonly format?: string;
  readonly enum?: readonly string[];
  readonly const?: string | boolean | number;
  readonly required?: readonly string[];
  readonly properties?: Readonly<Record<string, ContractSchema>>;
  readonly additionalProperties?: boolean;
  readonly items?: ContractSchema;
  readonly minimum?: number;
  readonly maximum?: number;
  readonly minLength?: number;
  readonly maxLength?: number;
  readonly minItems?: number;
  readonly maxItems?: number;
  readonly uniqueItems?: boolean;
  readonly pattern?: string;
  readonly oneOf?: readonly ContractSchema[];
  readonly allOf?: readonly ContractSchema[];
  readonly not?: ContractSchema;
}

export interface ContractParameter {
  readonly name: string;
  readonly location: string;
  readonly schema: ContractSchema;
  readonly required?: boolean;
}

export interface ContractOperation {
  readonly path: string;
  readonly method: string;
  readonly parameters: readonly ContractParameter[];
  readonly body?: WireReference;
  readonly responses: Readonly<Record<number, WireReference | null>>;
}

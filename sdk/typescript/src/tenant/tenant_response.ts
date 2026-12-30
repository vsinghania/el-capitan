import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import type { CurrentTenant, TenantBrokerCredentials } from './types/tenant.types.js';

export class TenantResponse {
  static currentTenant(value: JSONValue | undefined): CurrentTenant {
    const fields = Fields.object(value);
    return {
      id: Fields.id(fields.id),
      status: Fields.oneOf(fields.status, 'active', 'suspended')
    };
  }

  static brokerCredentials(value: JSONValue | undefined): TenantBrokerCredentials {
    const fields = Fields.object(value);
    const credentials = Fields.object(fields.broker_credentials);
    return {
      tenant_id: Fields.id(fields.tenant_id),
      broker_credentials: { url: Fields.string(credentials.url, /./) }
    };
  }
}

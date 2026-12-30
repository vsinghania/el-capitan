import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicApiClient } from '../transport/public_api_client.js';
import { TenantResponse as Response } from './tenant_response.js';
import type { TenantClientInterface } from './tenant_client_interface.js';
import type { CurrentTenant, TenantBrokerCredentials } from './types/tenant.types.js';

export class TenantClient implements TenantClientInterface {
  constructor(private readonly api: PublicApiClient) {}

  current(options?: RequestOptions): Promise<CurrentTenant> {
    return this.api.get(
      () => '/v1/tenants/me',
      json => Response.currentTenant(json),
      options
    );
  }

  getBrokerCredentials(options?: RequestOptions): Promise<TenantBrokerCredentials> {
    return this.api.get(
      () => '/v1/tenants/me/broker-credentials',
      json => Response.brokerCredentials(json),
      options
    );
  }
}

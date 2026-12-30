import type { RequestOptions } from '../common/types/request_options.types.js';
import type { CurrentTenant, TenantBrokerCredentials } from './types/tenant.types.js';

export interface TenantClientInterface {
  /** Read the tenant that owns the API key. This also works while the tenant is suspended. */
  current(options?: RequestOptions): Promise<CurrentTenant>;

  /**
   * Read the tenant's current RabbitMQ credentials without changing them. The API key
   * needs `can_read_broker_credentials`. Read them again after a rotation.
   */
  getBrokerCredentials(options?: RequestOptions): Promise<TenantBrokerCredentials>;
}

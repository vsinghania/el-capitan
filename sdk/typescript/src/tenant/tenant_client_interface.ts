import type { RequestOptions } from '../common/types/request_options.types.js';
import type { CurrentTenant } from './types/tenant.types.js';

export interface TenantClientInterface {
  /** Read the tenant that owns the API key. This also works while the tenant is suspended. */
  current(options?: RequestOptions): Promise<CurrentTenant>;
}

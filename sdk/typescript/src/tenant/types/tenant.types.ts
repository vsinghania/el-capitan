/** A suspended tenant's accepted work continues, but its client operations are rejected. */
export type TenantStatus = 'active' | 'suspended';

export interface CurrentTenant {
  id: string;
  status: TenantStatus;
}

export interface TenantBrokerCredentials {
  tenant_id: string;
  broker_credentials: {
    /** Contains the username and password. Pass it to a worker as `broker_url`. */
    url: string;
  };
}

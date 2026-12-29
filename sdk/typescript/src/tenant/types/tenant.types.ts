/** A suspended tenant's accepted work continues, but its client operations are rejected. */
export type TenantStatus = 'active' | 'suspended';

export interface CurrentTenant {
  id: string;
  status: TenantStatus;
}

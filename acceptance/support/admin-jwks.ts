import { getAcceptanceConfig, requireConfigValue } from './config'
import { AcceptanceHttpClient, createAdminClient } from './http'

// Mirrors URL_SIGNING_JWK_TYPES in src/config.ts: the key types the admin API can generate for
// url signing. Acceptance specs are black-box, so the list is repeated here instead of imported.
export const URL_SIGNING_KEY_TYPES = ['HS512', 'ES256'] as const
export type UrlSigningKeyType = (typeof URL_SIGNING_KEY_TYPES)[number]

// Mirrors JWK_KIND_STORAGE_URL_SIGNING / JWK_KIND_STORAGE_URL_STANDBY in src/internal/auth/jwks
export const STORAGE_URL_SIGNING_KIND = 'storage-url-signing-key'
export const STORAGE_URL_STANDBY_KIND = 'storage-url-standby-key'

// jwk `kty` (as reported by the admin jwks list) for each url signing key type
const KEY_TYPE_BY_KTY: Record<string, UrlSigningKeyType> = {
  oct: 'HS512',
  EC: 'ES256',
}

export interface UrlSigningKey {
  kid: string
  type: UrlSigningKeyType
}

export interface JwksListItem {
  active: boolean
  createdAt: string
  kid: string
  kind: string
  type: string
}

interface TenantSummary {
  id: string
}

/**
 * Thin wrapper over the admin API's url-signing key endpoints for one tenant.
 * Requires the `admin` capability (ACCEPTANCE_ADMIN_URL + ACCEPTANCE_ADMIN_API_KEY).
 */
export class AdminJwksClient {
  private constructor(
    private readonly client: AcceptanceHttpClient,
    private readonly headers: Record<string, string>,
    readonly tenantId: string
  ) {}

  static async create(): Promise<AdminJwksClient> {
    const config = getAcceptanceConfig()
    const client = createAdminClient()
    const headers = {
      apikey: requireConfigValue(config.adminApiKey, 'ACCEPTANCE_ADMIN_API_KEY'),
    }

    let tenantId = config.tenantId
    if (!tenantId) {
      const tenants = await client.request<TenantSummary[]>('GET', '/tenants', {
        expectedStatus: 200,
        headers,
      })
      tenantId = tenants.json?.[0]?.id
    }
    if (!tenantId) {
      throw new Error('Admin acceptance tests require ACCEPTANCE_TENANT_ID or at least one tenant')
    }

    return new AdminJwksClient(client, headers, tenantId)
  }

  async list(): Promise<JwksListItem[]> {
    const response = await this.client.request<JwksListItem[]>(
      'GET',
      `/tenants/${this.tenantId}/jwks`,
      { expectedStatus: 200, headers: this.headers }
    )
    return response.json ?? []
  }

  /** The key the tenant currently signs urls with, or undefined if it has none (legacy secret). */
  async getActiveUrlSigningKey(): Promise<UrlSigningKey | undefined> {
    const active = (await this.list()).find(
      (jwk) => jwk.active && jwk.kind === STORAGE_URL_SIGNING_KIND
    )
    if (!active) {
      return undefined
    }

    const type = KEY_TYPE_BY_KTY[active.type]
    if (!type) {
      throw new Error(
        `Active url signing key ${active.kid} has unsupported key type ${active.type}`
      )
    }
    return { kid: active.kid, type }
  }

  /** Generates a standby key of the given type. A swap promotes it to the signing key. */
  async createStandby(type: UrlSigningKeyType): Promise<UrlSigningKey> {
    const response = await this.client.request<{ kid: string }>(
      'POST',
      `/tenants/${this.tenantId}/jwks/url-signing/standby`,
      { body: { type }, expectedStatus: 201, headers: this.headers }
    )
    const kid = response.json?.kid
    if (typeof kid !== 'string' || kid.length === 0) {
      throw new Error('Admin standby JWKS response did not include a non-empty kid')
    }
    return { kid, type }
  }

  /**
   * Promotes a standby key to the signing key. The current signing key is demoted to standby
   * (still published and still valid for verification), so it can be swapped back in later.
   */
  async swapToStandby(kid: string, { tolerateMissing = false } = {}): Promise<void> {
    await this.client.request(
      'POST',
      `/tenants/${this.tenantId}/jwks/url-signing/standby/${kid}/swap`,
      {
        expectedStatus: tolerateMissing ? [201, 404] : 201,
        headers: this.headers,
      }
    )
  }

  /**
   * Permanently deletes a non-signing key, used for cleanup. The admin API only deletes inactive
   * keys, and a demoted signing key is a still-active standby, so it is deactivated first.
   * Already-deleted keys are fine. Throws for the current signing key, which can be neither
   * deactivated nor deleted.
   */
  async delete(kid: string): Promise<void> {
    await this.client.request('PUT', `/tenants/${this.tenantId}/jwks/${kid}`, {
      body: { active: false },
      expectedStatus: [200, 404],
      headers: this.headers,
    })
    await this.client.request('DELETE', `/tenants/${this.tenantId}/jwks/${kid}`, {
      expectedStatus: [204, 404],
      headers: this.headers,
    })
  }
}

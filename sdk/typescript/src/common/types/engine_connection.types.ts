export interface EngineConnection {
  readonly endpoint: string;
  readonly api_key: string;
  /**
   * The one origin outside loopback, such as `http://engine:8080`, that may receive the API key over plain HTTP.
   * For a private network on one machine only. Without it, every endpoint outside loopback requires HTTPS.
   */
  readonly insecure_http_origin?: string;
}

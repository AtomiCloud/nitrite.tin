# tin authentication (Logto M2M)

tin calls **zinc** with a Logto access token obtained via OAuth2 `client_credentials`
(`lib/auth`). Descope and its access keys are gone.

## Request

`POST <tokenEndpoint>` with `Authorization: Basic base64(clientId:clientSecret)`,
`Content-Type: application/x-www-form-urlencoded`, body
`grant_type=client_credentials&resource=<resource>` (+ `scope=<scopes>` only if set).
Local defaults: endpoint `http://localhost:3001/oidc/token`, resource `https://api.snatcherseal.local`,
issuer `http://localhost:3001/oidc`. **Scopes are empty by default** (API scopes are not used).

## Behaviour

- Token cached in memory until 30s before `expires_in`; refresh is single-flight.
- Failures are never cached; the next call retries.
- Request timeout `timeoutSeconds` (default 10).
- Errors carry status + OAuth `error` code only; never the secret, token or response body.

## Authorization in zinc

zinc reads the `roles` array in the access token (no scope→role mapping). The tin M2M app must
carry role **`tin`** (via Logto custom token claims). `AdminOrTin` endpoints accept it; `OnlyAdmin`
endpoints (e.g. withdrawal list guard) still require `admin` - tin is deliberately not granted admin.

## Configuration

File keys `auth.logto.{tokenEndpoint,clientId,clientSecret,resource,scopes,timeoutSeconds}`
(also `ATOMI_AUTH__LOGTO__*`). The shared env overlay wins (identical in helium):

| env | meaning |
|---|---|
| `SNATCHERSEAL_AUTH__TOKEN_ENDPOINT` | token URL |
| `SNATCHERSEAL_AUTH__CLIENT_ID` | M2M app id |
| `SNATCHERSEAL_AUTH__CLIENT_SECRET` | M2M app secret (secret store only) |
| `SNATCHERSEAL_AUTH__RESOURCE` | API resource indicator |
| `SNATCHERSEAL_AUTH__SCOPES` | space-separated scopes, empty by default |
| `SNATCHERSEAL_AUTH__TIMEOUT_SECONDS` | HTTP timeout |

Local run: map the zinc seed `.env` values `LOGTO_TIN_CLIENT_ID` / `LOGTO_TIN_CLIENT_SECRET` to
`SNATCHERSEAL_AUTH__CLIENT_ID` / `SNATCHERSEAL_AUTH__CLIENT_SECRET`. Never commit them.

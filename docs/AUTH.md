# tin authentication (Logto M2M)

tin calls **zinc** with a Logto access token obtained via OAuth2 `client_credentials`
(`lib/auth`). Descope and its access keys are gone.

## Request

`POST <tokenEndpoint>` with `Authorization: Basic base64(clientId:clientSecret)`,
`Content-Type: application/x-www-form-urlencoded`, body
`grant_type=client_credentials&resource=<resource>` + `scope=<scopes>`.
Local defaults: endpoint `http://localhost:3001/oidc/token`, resource `https://api.nitrite.local`,
issuer `http://localhost:3001/oidc`. **Scope defaults to `tin`**: the Logto M2M role `tin` owns the zinc API permission `tin`, and the token customizer maps the final token scope `tin` to `roles:["tin"]` (revoke the role and new tokens carry no roles).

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
| `NITRITE_AUTH__TOKEN_ENDPOINT` | token URL |
| `NITRITE_AUTH__CLIENT_ID` | M2M app id |
| `NITRITE_AUTH__CLIENT_SECRET` | M2M app secret (secret store only) |
| `NITRITE_AUTH__RESOURCE` | **Required.** Zinc API audience (absolute http(s) URI, no fragment or credentials); startup fails if empty or malformed |
| `NITRITE_AUTH__SCOPES` | space-separated scopes, default `tin` |
| `NITRITE_AUTH__TIMEOUT_SECONDS` | HTTP timeout |

Local run: map the zinc seed `.env` values `LOGTO_TIN_CLIENT_ID` / `LOGTO_TIN_CLIENT_SECRET` to
`NITRITE_AUTH__CLIENT_ID` / `NITRITE_AUTH__CLIENT_SECRET`. Never commit them.

## Deployment wiring

- `infra/consumer_chart` renders optional `secretKeyRef` env for all six `NITRITE_AUTH__*`
  variables (values `logtoAuth.{enabled,secretName,keys}`; secret defaults to `envFromSecret`, i.e. the
  Infisical/ExternalSecret-synced secret). Real values live only in that secret
  (keys `NITRITE_AUTH__CLIENT_ID` / `__CLIENT_SECRET` are the required ones); non-secret defaults are in
  `app/settings.*.yaml` (`auth.logto.*`). Nothing secret is written to the chart.
- The poller's helium Jobs (`lib/poller/job.go`) get the same six variables as optional `secretKeyRef`s
  from `poller.pollee.authSecretRef` (default `poller.pollee.secretRef`, the helium secret).

## Live check (local only)

Against an already-running local Logto + zinc (seed `.env` from zinc `infra/local/logto`); never starts
the pipeline or touches KTMB:

```bash
LOGTO_SEED_ENV=<zinc>/infra/local/logto/.env go test -tags live -count=1 -v -run TestLive ./lib/auth
```

Asserts: token has `roles=[tin]` and the right `aud`; no token → 401; tin provider → 200 on
`GET /api/v1.0/booking/refund` (AdminOrTin); plain user → 403.

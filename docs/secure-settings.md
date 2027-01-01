# Secure settings

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Secure settings live in the server's configuration directory. Set the directory with --config, the configPath server option, or ES_PATH_CONF. The default is ./config.

The server reads standard Elasticsearch 9.6 elasticsearch.keystore files and encrypted TypeScript keystores named elasticsearch-typescript.keystore. Existing Elasticsearch keystores remain compatible with the Elasticsearch keystore command line tool.

Set `ELASTICSEARCH_TS_KEYSTORE_PASSWORD` to load an encrypted keystore during startup. `ES_KEYSTORE_PASSPHRASE` is also accepted. Programmatic server users can pass `secureSettingsPassword` to `createElasticsearchServer`. Reload the settings after rotating the keystore.

When both files are present, the standard Elasticsearch keystore is used.

Create an encrypted TypeScript keystore from Node.js:

~~~ts
import { writeTypeScriptSecureSettingsKeystore } from "elasticsearch-typescript";

const password = process.env.ELASTICSEARCH_TS_KEYSTORE_PASSWORD;
if (!password) throw new Error("Set ELASTICSEARCH_TS_KEYSTORE_PASSWORD");

await writeTypeScriptSecureSettingsKeystore("./config", password, {
  "my.service.api_key": process.env.MY_SERVICE_API_KEY ?? "",
});
~~~

The writer creates the configuration directory as needed and stores the keystore with owner-only file permissions. Values may be strings or byte arrays.

GeoIP provider credentials use `ingest.geoip.downloader.maxmind.license_key` and `ingest.ip_location.downloader.ipinfo.token`. MaxMind account IDs are stored with the database configuration; keep license keys and IPinfo tokens in this keystore.

OpenID Connect realm client secrets use setting names such as `xpack.security.authc.realms.oidc.example.rp.client_secret`.

## ES|QL S3 data sources

Static S3 data source credentials are encrypted at rest with the node's inference encryption key. Data source API responses redact credential values, and encryption-key resets re-encrypt stored data source settings while resetting inference endpoints.

The server uses `dataPath/inference-secrets.key` for this encryption key. Keep the data directory protected and include it in the node's protected backups.

Custom S3-compatible endpoints use the node setting `esql.external.allowed_endpoint_hosts`. Add trusted `host:port` patterns in `elasticsearch.yml`:

~~~yaml
esql:
  external:
    allowed_endpoint_hosts:
      - "objects.internal.example:9000"
~~~

Set the default maximum schema width for federated file reads with the node setting `esql.external.schema_max_fields`. Dataset settings can set their own `schema_max_fields` value:

~~~yaml
esql:
  external:
    schema_max_fields: 1000
~~~

## SAML realm credentials

SAML realm signing and encryption credentials support PEM, PKCS#12, and JKS files. Resolve each file path from the configuration directory. Configure an encryption credential to publish service-provider encryption metadata and decrypt encrypted assertions and attributes. PEM keys use `signing.secure_key_passphrase` or `encryption.secure_key_passphrase` for encrypted private keys. Keystore credentials use `signing.keystore.secure_password` or `encryption.keystore.secure_password`, with the corresponding `secure_key_password` setting when the private-key password is distinct.

Keystore aliases can be selected with `signing.keystore.alias` and `encryption.keystore.alias`. The `keystore.type` setting accepts `jks` or `PKCS12` and can be inferred from `.p12`, `.pfx`, or `.pkcs12` file extensions. Configure `signing.saml_messages` with `AuthnRequest`, `LogoutRequest`, and `LogoutResponse` to choose which outbound SAML messages use the signing credential. Configure `exclude_roles` with role names that should be omitted from SAML role mappings.

Reload settings on a selected node:

~~~http
POST /_nodes/node-1/reload_secure_settings
{
  "secure_settings_password": "keystore-password"
}
~~~

Reload all nodes with transport TLS enabled:

~~~http
POST /_nodes/reload_secure_settings
{
  "secure_settings_password": "shared-keystore-password"
}
~~~

Each node response reports the setting names, keystore path, SHA-256 digest, and last-modified time. Per-node reload errors are included with the node results.

The library exports readSecureSettingsKeystore for Node.js applications that need to read either supported format.

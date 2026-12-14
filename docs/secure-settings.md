# Secure settings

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

import { readFile, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const [, , inputPath, outputPath = "docs/api-inventory.md"] = process.argv;
if (!inputPath) {
  throw new Error("Usage: node scripts/generate-api-inventory.mjs <elasticsearch-openapi.json> [output.md]");
}

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const specification = JSON.parse(await readFile(resolve(inputPath), "utf8"));
const methods = ["get", "put", "post", "delete", "patch", "head"];

function coreRoute(method, path) {
  if (path === "/_encryption/_reset" && method === "POST") return true;
  if ([
    "/_security/saml/prepare",
    "/_security/saml/authenticate",
    "/_security/saml/logout",
    "/_security/saml/invalidate",
    "/_security/saml/complete_logout",
  ].includes(path) && method === "POST") return true;
  if (path === "/_security/saml/metadata/{realm_name}" && method === "GET") return true;
  if (path === "/_dangling" && method === "GET") return true;
  if (path === "/_dangling/{index_uuid}" && ["POST", "DELETE"].includes(method)) return true;
  if (path === "/_ccr/stats" && method === "GET") return true;
  if (path === "/{index}/_ccr/follow" && method === "PUT") return true;
  if (path === "/{index}/_ccr/forget_follower" && method === "POST") return true;
  if (path === "/{index}/_ccr/info" && method === "GET") return true;
  if (path === "/{index}/_ccr/pause_follow" && method === "POST") return true;
  if (path === "/{index}/_ccr/resume_follow" && method === "POST") return true;
  if (path === "/{index}/_ccr/stats" && method === "GET") return true;
  if (path === "/{index}/_ccr/unfollow" && method === "POST") return true;
  if (path === "/_ccr/auto_follow" && method === "GET") return true;
  if (path === "/_ccr/auto_follow/{name}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_ccr/auto_follow/{name}/pause", "/_ccr/auto_follow/{name}/resume"].includes(path) && method === "POST") return true;
  if (path === "/_inference/_region_policy" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_inference" && method === "GET") return true;
  if (path === "/_inference/{inference_id}" && ["GET", "POST", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_inference/{inference_id}/_update" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/_all" && method === "GET") return true;
  if (path === "/_inference/{task_type}/{ai21_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{custom_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{mistral_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{llama_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{jinaai_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{voyageai_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{openai_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{cohere_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{anthropic_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{amazonbedrock_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{amazonsagemaker_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{azureaistudio_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{azureopenai_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{deepseek_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{huggingface_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{openshiftai_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{googleaistudio_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{googlevertexai_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{contextualai_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{elasticsearch_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{elser_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{alibabacloud_inference_id}" && method === "PUT") return true;
  if (path === "/_inference/{task_type}/{watsonx_inference_id}" && method === "PUT") return true;
  if (["/_inference/{task_type}/{fireworksai_inference_id}", "/_inference/{task_type}/{groq_inference_id}",
    "/_inference/{task_type}/{nvidia_inference_id}"].includes(path) && method === "PUT") return true;
  if (path === "/_inference/chat_completion/{inference_id}" && method === "POST") return true;
  if (path === "/_inference/{task_type}/{inference_id}" && ["GET", "POST", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_inference/{task_type}/{inference_id}/_update" && method === "PUT") return true;
  if (["completion", "embedding", "rerank", "sparse_embedding", "text_embedding", "decision", "document_extraction"].some((taskType) =>
    path === `/_inference/${taskType}/{inference_id}`) && method === "POST") return true;
  if (path === "/_inference/chat_completion/{inference_id}/_stream" && method === "POST") return true;
  if (path === "/_inference/completion/{inference_id}/_stream" && method === "POST") return true;
  if (path === "/_connector" && ["GET", "POST", "PUT"].includes(method)) return true;
  if (path === "/_connector/_sync_job" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_connector/_sync_job/{connector_sync_job_id}" && ["GET", "DELETE"].includes(method)) return true;
  if (["/_connector/_sync_job/{connector_sync_job_id}/_cancel", "/_connector/_sync_job/{connector_sync_job_id}/_check_in",
    "/_connector/_sync_job/{connector_sync_job_id}/_claim", "/_connector/_sync_job/{connector_sync_job_id}/_error",
    "/_connector/_sync_job/{connector_sync_job_id}/_stats"].includes(path) && method === "PUT") return true;
  if (path === "/_connector/{connector_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_connector/{connector_id}/_api_key_id", "/_connector/{connector_id}/_check_in", "/_connector/{connector_id}/_configuration",
    "/_connector/{connector_id}/_error", "/_connector/{connector_id}/_features", "/_connector/{connector_id}/_filtering",
    "/_connector/{connector_id}/_filtering/_activate", "/_connector/{connector_id}/_filtering/_validation",
    "/_connector/{connector_id}/_index_name", "/_connector/{connector_id}/_name", "/_connector/{connector_id}/_native",
    "/_connector/{connector_id}/_pipeline", "/_connector/{connector_id}/_scheduling", "/_connector/{connector_id}/_service_type",
    "/_connector/{connector_id}/_status"].includes(path) && method === "PUT") return true;
  if (path === "/" && ["GET", "HEAD"].includes(method)) return true;
  if (path === "/_features" && method === "GET") return true;
  if (path === "/_features/_reset" && method === "POST") return true;
  if (path === "/_reindex" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_reindex/{task_id}" && method === "GET") return true;
  if (path === "/_reindex/{task_id}/_cancel" && method === "POST") return true;
  if (path === "/_reindex/{task_id}/_rethrottle" && method === "POST") return true;
  if (["/_delete_by_query/{task_id}/_rethrottle", "/_update_by_query/{task_id}/_rethrottle"].includes(path) && method === "POST") return true;
  if (path === "/_query_rules" && method === "GET") return true;
  if (path === "/_query_rules/{ruleset_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_query_rules/{ruleset_id}/_rule/{rule_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_query_rules/{ruleset_id}/_test" && method === "POST") return true;
  if (path === "/_security/role_mapping" && method === "GET") return true;
  if (path === "/_security/role_mapping/{name}" && ["GET", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (path === "/_security/delegate_pki" && method === "POST") return true;
  if (["/_security/enroll/kibana", "/_security/enroll/node"].includes(path) && method === "GET") return true;
  if (["/_security/oidc/authenticate", "/_security/oidc/logout", "/_security/oidc/prepare"].includes(path) && method === "POST") return true;
  if (path === "/_security/settings" && ["GET", "PUT"].includes(method)) return true;
  if (path === "/_security/service" && method === "GET") return true;
  if (path === "/_security/service/{namespace}" && method === "GET") return true;
  if (path === "/_security/service/{namespace}/{service}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_security/service/{namespace}/{service}/credential" && method === "GET") return true;
  if (path === "/_security/service/{namespace}/{service}/credential/token" && method === "POST") return true;
  if (path === "/_security/service/{namespace}/{service}/credential/token/{name}" && ["POST", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_security/service/{namespace}/{service}/credential/token/{name}/_clear_cache" && method === "POST") return true;
  if (path === "/_security/cross_cluster/api_key" && method === "POST") return true;
  if (path === "/_security/cross_cluster/api_key/{id}" && method === "PUT") return true;
  if (path === "/_security/role" && ["GET", "POST", "DELETE"].includes(method)) return true;
  if (path === "/_security/role/{name}" && ["GET", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (path === "/_security/role/{name}/_clear_cache" && method === "POST") return true;
  if (path === "/_security/realm/{realms}/_clear_cache" && method === "POST") return true;
  if (path === "/_security/stats" && method === "GET") return true;
  if (path === "/_security/api_key/_bulk_update" && method === "POST") return true;
  if (path === "/_security/api_key/{id}" && method === "PUT") return true;
  if (path === "/_security/api_key/{ids}/_clear_cache" && method === "POST") return true;
  if (path === "/_security/api_key/grant" && method === "POST") return true;
  if (path === "/_security/api_key/clone" && ["POST", "PUT"].includes(method)) return true;
  if (path === "/_snapshot" && method === "GET") return true;
  if (path === "/_snapshot/_status" && method === "GET") return true;
  if (path === "/_snapshot/{repository}" && ["GET", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (path === "/_snapshot/{repository}/_status" && method === "GET") return true;
  if (["/_analyze", "/_cleanup", "/_verify", "/_verify_integrity"].some((suffix) =>
    path === `/_snapshot/{repository}${suffix}`) && method === "POST") return true;
  if (["GET", "POST", "PUT", "DELETE"].includes(method) && path === "/_snapshot/{repository}/{snapshot}") return true;
  if (path === "/_snapshot/{repository}/{snapshot}/_status" && method === "GET") return true;
  if (path === "/_snapshot/{repository}/{snapshot}/_restore" && method === "POST") return true;
  if (path === "/_snapshot/{repository}/{snapshot}/_clone/{target_snapshot}" && method === "PUT") return true;
  if (path === "/_cluster/allocation/explain" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ilm/policy" && method === "GET") return true;
  if (path === "/_ilm/policy/{policy}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_ilm/start", "/_ilm/stop", "/_ilm/migrate_to_data_tiers"].includes(path) && method === "POST") return true;
  if (path === "/_ml/info" && method === "GET") return true;
  if (["/_ml/memory/_stats", "/_ml/memory/{node_id}/_stats"].includes(path) && method === "GET") return true;
  if (path === "/_ml/set_upgrade_mode" && method === "POST") return true;
  if (path === "/_ml/trained_models" && method === "GET") return true;
  if (path === "/_ml/trained_models/_stats" && method === "GET") return true;
  if (path === "/_ml/trained_models/{model_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_ml/trained_models/{model_id}/_infer" && method === "POST") return true;
  if (path === "/_ml/trained_models/{model_id}/_stats" && method === "GET") return true;
  if (path === "/_ml/trained_models/{model_id}/definition/{part}" && method === "PUT") return true;
  if (["/_ml/trained_models/{model_id}/deployment/_start", "/_ml/trained_models/{model_id}/deployment/_stop",
    "/_ml/trained_models/{model_id}/deployment/_update"].includes(path) && method === "POST") return true;
  if (path === "/_ml/trained_models/{model_id}/deployment/cache/_clear" && method === "POST") return true;
  if (path === "/_ml/trained_models/{model_id}/model_aliases/{model_alias}" && ["PUT", "DELETE"].includes(method)) return true;
  if (path === "/_ml/trained_models/{model_id}/vocabulary" && method === "PUT") return true;
  if (["/_ml/_delete_expired_data", "/_ml/_delete_expired_data/{job_id}"].includes(path) && method === "DELETE") return true;
  if (path === "/_ml/data_frame/_evaluate" && method === "POST") return true;
  if (path === "/_ml/data_frame/analytics" && method === "GET") return true;
  if (["/_ml/data_frame/analytics/_explain", "/_ml/data_frame/analytics/_preview"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/data_frame/analytics/_stats" && method === "GET") return true;
  if (path === "/_ml/data_frame/analytics/{id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_ml/data_frame/analytics/{id}/_explain", "/_ml/data_frame/analytics/{id}/_preview"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (["/_ml/data_frame/analytics/{id}/_start", "/_ml/data_frame/analytics/{id}/_stop",
    "/_ml/data_frame/analytics/{id}/_update"].includes(path) && method === "POST") return true;
  if (path === "/_ml/data_frame/analytics/{id}/_stats" && method === "GET") return true;
  if (["/_ml/anomaly_detectors", "/_ml/anomaly_detectors/_stats"].includes(path) && method === "GET") return true;
  if (path === "/_ml/anomaly_detectors/_estimate_model_memory" && method === "POST") return true;
  if (path === "/_ml/anomaly_detectors/{job_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_ml/anomaly_detectors/{job_id}/_close", "/_ml/anomaly_detectors/{job_id}/_open", "/_ml/anomaly_detectors/{job_id}/_update"].includes(path)
    && method === "POST") return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/_forecast" && ["POST", "DELETE"].includes(method)) return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/_forecast/{forecast_id}" && method === "DELETE") return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/_stats" && method === "GET") return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/_data" && method === "POST") return true;
  if (["/_ml/anomaly_detectors/{job_id}/_flush", "/_ml/anomaly_detectors/{job_id}/_reset"].includes(path)
    && method === "POST") return true;
  if (["/_ml/anomaly_detectors/{job_id}/results/records", "/_ml/anomaly_detectors/{job_id}/results/buckets"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (["/_ml/anomaly_detectors/{job_id}/results/influencers", "/_ml/anomaly_detectors/{job_id}/results/overall_buckets"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/results/categories" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/results/categories/{category_id}" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/results/buckets/{timestamp}" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/model_snapshots" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}" && ["GET", "POST", "DELETE"].includes(method)) return true;
  if (["/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}/_revert",
    "/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}/_update",
    "/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}/_upgrade"].includes(path) && method === "POST") return true;
  if (path === "/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}/_upgrade/_stats" && method === "GET") return true;
  if (["/_ml/datafeeds", "/_ml/datafeeds/_stats"].includes(path) && method === "GET") return true;
  if (["/_ml/datafeeds/_preview", "/_ml/datafeeds/{datafeed_id}/_preview"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/datafeeds/{datafeed_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_ml/datafeeds/{datafeed_id}/_stats"].includes(path) && method === "GET") return true;
  if (["/_ml/datafeeds/{datafeed_id}/_start", "/_ml/datafeeds/{datafeed_id}/_stop", "/_ml/datafeeds/{datafeed_id}/_update"].includes(path)
    && method === "POST") return true;
  if (path === "/_ml/filters" && method === "GET") return true;
  if (path === "/_ml/filters/{filter_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_ml/filters/{filter_id}/_update" && method === "POST") return true;
  if (path === "/_ml/calendars" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/calendars/{calendar_id}" && ["GET", "POST", "PUT", "DELETE"].includes(method)) return true;
  if (["/_ml/calendars/{calendar_id}/events"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ml/calendars/{calendar_id}/events/{event_id}" && method === "DELETE") return true;
  if (path === "/_ml/calendars/{calendar_id}/jobs/{job_id}" && ["PUT", "DELETE"].includes(method)) return true;
  if (path === "/_ilm/status" && method === "GET") return true;
  if (path === "/_ilm/move/{index}" && method === "POST") return true;
  if (path === "/{index}/_ilm/explain" && method === "GET") return true;
  if (["/{index}/_ilm/remove", "/{index}/_ilm/retry"].includes(path) && method === "POST") return true;
  if (path === "/_slm/_execute_retention" && method === "POST") return true;
  if (path === "/_slm/policy" && method === "GET") return true;
  if (path === "/_slm/policy/{policy_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_slm/policy/{policy_id}/_execute" && method === "PUT") return true;
  if (["/_slm/start", "/_slm/stop"].includes(path) && method === "POST") return true;
  if (path === "/_slm/stats" && method === "GET") return true;
  if (path === "/_slm/status" && method === "GET") return true;
  if (["/_searchable_snapshots/{node_id}/cache/stats", "/_searchable_snapshots/cache/stats"].includes(path) && method === "GET") return true;
  if (path === "/_searchable_snapshots/cache/clear" && method === "POST") return true;
  if (path === "/_searchable_snapshots/stats" && method === "GET") return true;
  if (path === "/_snapshot/{repository}/{snapshot}/_mount" && method === "POST") return true;
  if (path === "/{index}/_searchable_snapshots/cache/clear" && method === "POST") return true;
  if (path === "/{index}/_searchable_snapshots/stats" && method === "GET") return true;
  if (path === "/{index}/_field_usage_stats" && method === "GET") return true;
  if (path === "/_cluster/reroute" && method === "POST") return true;
  if (path === "/_cluster/voting_config_exclusions" && ["POST", "DELETE"].includes(method)) return true;
  if (["/_cluster/stats", "/_cluster/stats/nodes/{node_id}"].includes(path) && method === "GET") return true;
  if (path === "/_cluster/pending_tasks" && method === "GET") return true;
  if (path === "/_info/{target}" && method === "GET") return true;
  if (path === "/_remote/info" && method === "GET") return true;
  if (["/_cluster/state", "/_cluster/state/{metric}", "/_cluster/state/{metric}/{index}"].includes(path) && method === "GET") return true;
  if (["/_tasks", "/_tasks/{task_id}"].includes(path) && method === "GET") return true;
  if (["/_tasks/_cancel", "/_tasks/{task_id}/_cancel"].includes(path) && method === "POST") return true;
  if (path === "/_cluster/settings" && ["GET", "PUT"].includes(method)) return true;
  if (/^\/_cluster\/health(?:\/[^/]+)?$/.test(path) && ["GET", "HEAD"].includes(method)) return true;
  if (["/_cat/indices", "/_cat/indices/{index}", "/_cat/shards", "/_cat/shards/{index}", "/_cat/health", "/_cat/nodes",
    "/_cat/aliases", "/_cat/aliases/{name}", "/_cat/component_templates", "/_cat/component_templates/{name}",
    "/_cat/templates", "/_cat/templates/{name}", "/_cat/master", "/_cat/repositories", "/_cat/snapshots", "/_cat/snapshots/{repository}",
    "/_cat/allocation", "/_cat/allocation/{node_id}", "/_cat/nodeattrs", "/_cat/pending_tasks", "/_cat/plugins", "/_cat/tasks",
    "/_cat/fielddata", "/_cat/fielddata/{fields}", "/_cat/recovery", "/_cat/recovery/{index}", "/_cat/segments", "/_cat/segments/{index}",
    "/_cat/transforms", "/_cat/transforms/{transform_id}", "/_cat/circuit_breaker", "/_cat/circuit_breaker/{circuit_breaker_patterns}",
    "/_cat/thread_pool", "/_cat/thread_pool/{thread_pool_patterns}", "/_cat/ml/anomaly_detectors", "/_cat/ml/anomaly_detectors/{job_id}",
    "/_cat/ml/data_frame/analytics", "/_cat/ml/data_frame/analytics/{id}",
    "/_cat/ml/datafeeds", "/_cat/ml/datafeeds/{datafeed_id}", "/_cat/ml/trained_models", "/_cat/ml/trained_models/{model_id}", "/_cat"].includes(path) && method === "GET") return true;
  if (["/_cat/count", "/_cat/count/{index}"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/_nodes" && method === "GET") return true;
  if (path === "/_nodes/{node_id}" && method === "GET") return true;
  if (["/_nodes/hot_threads", "/_nodes/{node_id}/hot_threads"].includes(path) && method === "GET") return true;
  if (path === "/_nodes/{node_id}/_repositories_metering" && method === "GET") return true;
  if (path === "/_nodes/{node_id}/_repositories_metering/{max_archive_version}" && method === "DELETE") return true;
  if (["/_nodes/reload_secure_settings", "/_nodes/{node_id}/reload_secure_settings"].includes(path) && method === "POST") return true;
  if (["/_nodes/usage", "/_nodes/usage/{metric}", "/_nodes/{node_id}/usage", "/_nodes/{node_id}/usage/{metric}"].includes(path) && method === "GET") return true;
  if (["/_nodes/{metric}", "/_nodes/{node_id}/{metric}"].includes(path) && method === "GET") return true;
  if (["/_nodes/stats", "/_nodes/{node_id}/stats", "/_nodes/stats/{metric}", "/_nodes/{node_id}/stats/{metric}",
    "/_nodes/stats/{metric}/{index_metric}", "/_nodes/{node_id}/stats/{metric}/{index_metric}"].includes(path) && method === "GET") return true;
  if (["/_bulk", "/{index}/_bulk"].includes(path) && ["POST", "PUT"].includes(method)) return true;
  if (["/_mget", "/{index}/_mget"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_mtermvectors", "/{index}/_mtermvectors"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/{index}/_termvectors", "/{index}/_termvectors/{id}"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_msearch", "/{index}/_msearch"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_msearch/template", "/{index}/_msearch/template"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_rank_eval", "/{index}/_rank_eval"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/_application/search_application" && method === "GET") return true;
  if (path === "/_application/search_application/{name}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_application/search_application/{name}/_render_query" && method === "POST") return true;
  if (path === "/_application/search_application/{name}/_search" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_synonyms" && method === "GET") return true;
  if (path === "/_synonyms/{id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_synonyms/{set_id}/{rule_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_search_shards", "/{index}/_search_shards"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/{index}/_knn_eval" && ["GET", "POST"].includes(method)) return true;
  if (path === "/{index}/_mvt/{field}/{zoom}/{x}/{y}" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_script_context" && method === "GET") return true;
  if (path === "/_script_language" && method === "GET") return true;
  if (path === "/_scripts/painless/_execute" && ["GET", "POST"].includes(method)) return true;
  if ((path === "/_async_search" || path === "/{index}/_async_search") && method === "POST") return true;
  if (path === "/_async_search/{id}" && ["GET", "DELETE"].includes(method)) return true;
  if (path === "/_async_search/status/{id}" && method === "GET") return true;
  if ((path === "/_pit" && method === "DELETE") || (path === "/{index}/_pit" && method === "POST")) return true;
  if (path === "/{index}/_terms_enum" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_scripts/{id}" && ["GET", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (path === "/_scripts/{id}/{context}" && ["PUT", "POST"].includes(method)) return true;
  if (["/_render/template", "/_render/template/{id}"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_search/template", "/{index}/_search/template"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_search/scroll", "/_search/scroll/{scroll_id}"].includes(path) && ["GET", "POST", "DELETE"].includes(method)) return true;
  if (["/{index}/_delete_by_query", "/{index}/_update_by_query"].includes(path) && method === "POST") return true;
  if (path === "/{index}/_explain/{id}" && ["GET", "POST"].includes(method)) return true;
  if (["/_field_caps", "/{index}/_field_caps"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/{index}/_disk_usage" && method === "POST") return true;
  if (["/_analyze", "/{index}/_analyze"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/{index}/_reload_search_analyzers" && ["GET", "POST"].includes(method)) return true;
  if (["/_validate/query", "/{index}/_validate/query"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_search", "/{index}/_search"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_count", "/{index}/_count"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/{index}" && ["GET", "HEAD", "PUT", "DELETE"].includes(method)) return true;
  if (["/{index}/_open", "/{index}/_close"].includes(path) && method === "POST") return true;
  if (/^\/{index}\/_(?:doc|create)(?:\/{id})?$/.test(path) && ["GET", "HEAD", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (/^\/{index}\/_(?:source|update)\/{id}$/.test(path) && ["GET", "HEAD", "POST"].includes(method)) return true;
  if (["/_refresh", "/{index}/_refresh"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_flush", "/{index}/_flush"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_forcemerge", "/{index}/_forcemerge"].includes(path) && method === "POST") return true;
  if (["/_stats", "/_stats/{metric}", "/{index}/_stats", "/{index}/_stats/{metric}"].includes(path) && method === "GET") return true;
  if (["/_segments", "/{index}/_segments", "/_recovery", "/{index}/_recovery", "/_shard_stores", "/{index}/_shard_stores"].includes(path) && method === "GET") return true;
  if (["/_cache/clear", "/{index}/_cache/clear"].includes(path) && method === "POST") return true;
  if (["GET", "PUT"].includes(method) && (path === "/_mapping" || path === "/{index}/_mapping")) return true;
  if (path === "/{index}/_mapping" && method === "POST") return true;
  if (["/_mapping/field/{fields}", "/{index}/_mapping/field/{fields}"].includes(path) && method === "GET") return true;
  if (path === "/{index}/_block/{block}" && ["PUT", "DELETE"].includes(method)) return true;
  if (["/{index}/_clone/{target}", "/{index}/_shrink/{target}", "/{index}/_split/{target}"].includes(path)
    && ["PUT", "POST"].includes(method)) return true;
  if (["GET", "PUT"].includes(method) && (path === "/_settings" || path === "/{index}/_settings")) return true;
  if (["/_settings/{name}", "/{index}/_settings/{name}"].includes(path) && method === "GET") return true;
  if (path === "/_aliases" && ["POST", "PUT"].includes(method)) return true;
  if (path === "/_alias" && method === "GET") return true;
  if (path === "/_alias/{name}" && ["GET", "HEAD"].includes(method)) return true;
  if (/^\/{index}\/_(?:alias|aliases)$/.test(path) && method === "GET") return true;
  if (/^\/{index}\/_(?:alias|aliases)\/{name}$/.test(path) && ["GET", "HEAD", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (path === "/_resolve/index/{name}" && ["GET", "POST"].includes(method)) return true;
  if (["/_resolve/cluster", "/_resolve/cluster/{name}"].includes(path) && method === "GET") return true;
  if (["/_data_stream", "/_data_stream/{name}"].includes(path) && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_data_stream/_promote/{name}" && method === "POST") return true;
  if (path === "/_data_stream/_migrate/{name}" && method === "POST") return true;
  if (path === "/_data_stream/_modify" && method === "POST") return true;
  if (["/_data_stream/_stats", "/_data_stream/{name}/_stats"].includes(path) && method === "GET") return true;
  if (path === "/_data_stream/{name}/_mappings" && ["GET", "PUT"].includes(method)) return true;
  if (path === "/_data_stream/{name}/_settings" && ["GET", "PUT"].includes(method)) return true;
  if (path === "/_data_stream/{name}/_options" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_data_stream/{name}/_lifecycle" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_lifecycle/stats" && method === "GET") return true;
  if (path === "/{index}/_downsample/{target_index}" && method === "POST") return true;
  if (path === "/{index}/_lifecycle/explain" && method === "GET") return true;
  if (["/{alias}/_rollover", "/{alias}/_rollover/{new_index}"].includes(path) && method === "POST") return true;
  if (["/_index_template", "/_index_template/{name}"].includes(path) && ["GET", "PUT", "POST", "DELETE", "HEAD"].includes(method)) return true;
  if (["/_index_template/_simulate", "/_index_template/_simulate/{name}", "/_index_template/_simulate_index/{name}"].includes(path) && method === "POST") return true;
  if (path === "/_template" && method === "GET") return true;
  if (path === "/_template/{name}" && ["GET", "PUT", "POST", "DELETE", "HEAD"].includes(method)) return true;
  if (["/_component_template", "/_component_template/{name}"].includes(path) && ["GET", "PUT", "POST", "DELETE", "HEAD"].includes(method)) return true;
  if (["/_sql", "/_sql/translate"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/_query" && method === "POST") return true;
  if (path === "/_query/async" && method === "POST") return true;
  if (path === "/_query/async/{id}" && ["GET", "DELETE"].includes(method)) return true;
  if (path === "/_query/async/{id}/stop" && method === "POST") return true;
  if (path === "/_query/data_source" && method === "GET") return true;
  if (path === "/_query/data_source/{name}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_query/dataset" && method === "GET") return true;
  if (path === "/_query/dataset/{name}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_query/queries", "/_query/queries/{id}"].includes(path) && method === "GET") return true;
  if (path === "/_enrich/_stats" && method === "GET") return true;
  if (path === "/_enrich/policy" && method === "GET") return true;
  if (path === "/_enrich/policy/{name}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_enrich/policy/{name}/_execute" && method === "PUT") return true;
  if (path === "/_application/analytics" && method === "GET") return true;
  if (path === "/_application/analytics/{name}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_application/analytics/{collection_name}/event/{event_type}" && method === "POST") return true;
  if (["/_fleet/_fleet_msearch", "/{index}/_fleet/_fleet_msearch"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/{index}/_fleet/_fleet_search" && ["GET", "POST"].includes(method)) return true;
  if (path === "/{index}/_fleet/global_checkpoints" && method === "GET") return true;
  if (path === "/_transform" && method === "GET") return true;
  if (path === "/_transform/{transform_id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_transform/_node_stats" && method === "GET") return true;
  if (["/_transform/_preview", "/_transform/{transform_id}/_preview"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/_transform/{transform_id}/_stats" && method === "GET") return true;
  if (["/_transform/{transform_id}/_reset", "/_transform/{transform_id}/_schedule_now", "/_transform/{transform_id}/_start",
    "/_transform/{transform_id}/_stop", "/_transform/{transform_id}/_update"].includes(path) && method === "POST") return true;
  if (["/_transform/_upgrade", "/_transform/set_upgrade_mode"].includes(path) && method === "POST") return true;
  if (["/_rollup/data", "/_rollup/data/{id}"].includes(path) && method === "GET") return true;
  if (path === "/_rollup/job" && method === "GET") return true;
  if (path === "/_rollup/job/{id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_rollup/job/{id}/_start", "/_rollup/job/{id}/_stop"].includes(path) && method === "POST") return true;
  if (path === "/{index}/_rollup_search" && ["GET", "POST"].includes(method)) return true;
  if (path === "/{index}/_rollup/data" && method === "GET") return true;
  if (path === "/_create_from/{source}/{dest}" && ["POST", "PUT"].includes(method)) return true;
  if (path === "/_migration/deprecations" && method === "GET") return true;
  if (path === "/{index}/_migration/deprecations" && method === "GET") return true;
  if (path === "/_migration/reindex" && method === "POST") return true;
  if (path === "/_migration/reindex/{index}/_cancel" && method === "POST") return true;
  if (path === "/_migration/reindex/{index}/_status" && method === "GET") return true;
  if (path === "/_migration/system_features" && ["GET", "POST"].includes(method)) return true;
  if (["/_watcher/watch/{watch_id}/_ack", "/_watcher/watch/{watch_id}/_ack/{action_id}",
    "/_watcher/watch/{watch_id}/_activate", "/_watcher/watch/{watch_id}/_deactivate"].includes(path)
    && ["POST", "PUT"].includes(method)) return true;
  if (path === "/_watcher/watch/{id}" && ["GET", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (["/_watcher/watch/{id}/_execute", "/_watcher/watch/_execute"].includes(path) && ["POST", "PUT"].includes(method)) return true;
  if (path === "/_watcher/settings" && ["GET", "PUT"].includes(method)) return true;
  if (path === "/_watcher/_query/watches" && ["GET", "POST"].includes(method)) return true;
  if (["/_watcher/_start", "/_watcher/_stop"].includes(path) && method === "POST") return true;
  if (["/_watcher/stats", "/_watcher/stats/{metric}"].includes(path) && method === "GET") return true;
  if (["/_health_report", "/_health_report/{feature}"].includes(path) && method === "GET") return true;
  if (["/_xpack", "/_xpack/usage"].includes(path) && method === "GET") return true;
  if (path === "/_streams/status" && method === "GET") return true;
  if (["/_streams/{name}/_enable", "/_streams/{name}/_disable"].includes(path) && method === "POST") return true;
  if (path === "/{index}/_graph/explore" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_eql/search/{id}" && ["GET", "DELETE"].includes(method)) return true;
  if (path === "/_eql/search/status/{id}" && method === "GET") return true;
  if (path === "/{index}/_eql/search" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_query/view" && method === "GET") return true;
  if (path === "/_query/view/{name}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_sql/close" && method === "POST") return true;
  if (["/_sql/async/{id}", "/_sql/async/status/{id}"].includes(path) && method === "GET") return true;
  if (path === "/_sql/async/delete/{id}" && method === "DELETE") return true;
  if (["/_ingest/pipeline", "/_ingest/pipeline/{id}"].includes(path) && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (["/_ingest/pipeline/_simulate", "/_ingest/pipeline/{id}/_simulate"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (["/_ingest/_simulate", "/_ingest/{index}/_simulate"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/_ingest/geoip/database" && method === "GET") return true;
  if (path === "/_ingest/geoip/database/{id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_ingest/geoip/stats" && method === "GET") return true;
  if (path === "/_ingest/ip_location/database" && method === "GET") return true;
  if (path === "/_ingest/ip_location/database/{id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_ingest/processor/grok" && method === "GET") return true;
  if (path === "/_text_structure/find_field_structure" && method === "GET") return true;
  if (path === "/_text_structure/find_message_structure" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_text_structure/find_structure" && method === "POST") return true;
  if (path === "/_text_structure/test_grok_pattern" && ["GET", "POST"].includes(method)) return true;
  if (path === "/_logstash/pipeline" && method === "GET") return true;
  if (path === "/_logstash/pipeline/{id}" && ["GET", "PUT", "DELETE"].includes(method)) return true;
  if (path === "/_license" && ["GET", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (["/_license/basic_status", "/_license/trial_status"].includes(path) && method === "GET") return true;
  if (["/_license/start_basic", "/_license/start_trial"].includes(path) && method === "POST") return true;
  if (path === "/_security/_authenticate" && method === "GET") return true;
  if (path === "/_security/oauth2/token" && ["POST", "DELETE"].includes(method)) return true;
  if (path === "/_security/profile/_activate" && method === "POST") return true;
  if (["/_security/profile/_has_privileges", "/_security/profile/_suggest"].includes(path) && ["GET", "POST"].includes(method)) return true;
  if (path === "/_security/profile/{uid}" && method === "GET") return true;
  if (["/_security/profile/{uid}/_data", "/_security/profile/{uid}/_disable", "/_security/profile/{uid}/_enable"].includes(path)
    && ["POST", "PUT"].includes(method)) return true;
  if (["/_security/_query/api_key", "/_security/_query/role", "/_security/_query/user"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (path === "/_security/privilege" && ["GET", "POST", "PUT"].includes(method)) return true;
  if (path === "/_security/privilege/_builtin" && method === "GET") return true;
  if (path === "/_security/privilege/{application}" && method === "GET") return true;
  if (path === "/_security/privilege/{application}/_clear_cache" && method === "POST") return true;
  if (path === "/_security/privilege/{application}/{name}" && ["GET", "DELETE"].includes(method)) return true;
  if (["/_prometheus/api/v1/label/{name}/values", "/_prometheus/{index}/api/v1/label/{name}/values"].includes(path)
    && method === "GET") return true;
  if (["/_prometheus/api/v1/labels", "/_prometheus/{index}/api/v1/labels"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (["/_prometheus/api/v1/metadata", "/_prometheus/{index}/api/v1/metadata"].includes(path)
    && method === "GET") return true;
  if (["/_prometheus/api/v1/query", "/_prometheus/{index}/api/v1/query",
    "/_prometheus/api/v1/query_range", "/_prometheus/{index}/api/v1/query_range"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (["/_prometheus/api/v1/series", "/_prometheus/{index}/api/v1/series"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (["/_prometheus/api/v1/status/buildinfo", "/_prometheus/{index}/api/v1/status/buildinfo"].includes(path)
    && method === "GET") return true;
  if ([
    "/_prometheus/api/v1/write",
    "/_prometheus/metrics/{dataset}/api/v1/write",
    "/_prometheus/metrics/{dataset}/{namespace}/api/v1/write",
  ].includes(path) && method === "POST") return true;
  if (path === "/_ssl/certificates" && method === "GET") return true;
  if (path === "/_security/user" && method === "GET") return true;
  if (path === "/_security/user/{username}" && ["GET", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (path === "/_security/user/{username}/_password" && ["PUT", "POST"].includes(method)) return true;
  if (["/_security/user/_password", "/_security/user/{username}/_disable", "/_security/user/{username}/_enable"].includes(path)
    && ["PUT", "POST"].includes(method)) return true;
  if (path === "/_security/user/_privileges" && method === "GET") return true;
  if (["/_security/user/_has_privileges", "/_security/user/{user}/_has_privileges"].includes(path)
    && ["GET", "POST"].includes(method)) return true;
  if (path === "/_security/role" && method === "GET") return true;
  if (path === "/_security/role/{name}" && ["GET", "PUT", "POST", "DELETE"].includes(method)) return true;
  if (path === "/_security/api_key" && ["GET", "POST", "PUT", "DELETE"].includes(method)) return true;
  return false;
}

const operations = [];
for (const [path, pathItem] of Object.entries(specification.paths ?? {})) {
  for (const method of methods) {
    const operation = pathItem[method];
    if (!operation) continue;
    for (const group of operation.tags?.length ? operation.tags : ["other"]) {
      operations.push({
        group,
        method: method.toUpperCase(),
        path,
        summary: String(operation.summary ?? operation.operationId ?? "").replaceAll("|", "\\|"),
        status: coreRoute(method.toUpperCase(), path) ? "Core route in place" : "On roadmap",
      });
    }
  }
}
operations.sort((left, right) => left.group.localeCompare(right.group) || left.path.localeCompare(right.path) || left.method.localeCompare(right.method));

const totals = new Map();
for (const operation of operations) {
  const entry = totals.get(operation.group) ?? { all: 0, core: 0 };
  entry.all += 1;
  if (operation.status === "Core route in place") entry.core += 1;
  totals.set(operation.group, entry);
}
const coreCount = operations.filter((operation) => operation.status === "Core route in place").length;
const rows = [...totals].sort(([left], [right]) => left.localeCompare(right))
  .map(([group, counts]) => `| ${group} | ${counts.all} | ${counts.core} |`);
const endpointRows = operations.map((operation) => `| ${operation.status} | ${operation.method} | \`${operation.path}\` | ${operation.group} | ${operation.summary} |`);
const document = [
  "# Elasticsearch 9.6 API inventory",
  "",
  `This inventory is generated from the Elasticsearch API Specification. It contains ${operations.length} operations across ${totals.size} API groups; ${coreCount} operation paths currently have core HTTP routes. The route-status field tracks each API path as implementation grows, while request semantics and response compatibility expand with each feature area.`,
  "",
  "## Coverage by API group",
  "",
  "| API group | Operations | Core routes |",
  "| --- | ---: | ---: |",
  ...rows,
  "",
  "## Operation inventory",
  "",
  "| Status | Method | Path | API group | Operation |",
  "| --- | --- | --- | --- | --- |",
  ...endpointRows,
  "",
  "Regenerate with `node scripts/generate-api-inventory.mjs <elasticsearch-openapi.json>`. The official specification is available from the `9.6` branch of [elasticsearch-specification](https://github.com/elastic/elasticsearch-specification).",
  "",
].join("\n");

const destination = resolve(root, outputPath);
await writeFile(destination, document, "utf8");
console.info(`Wrote ${operations.length} API operations to ${destination}`);

import { badRequest } from "./errors.js";
import type { ElasticsearchEngine } from "./engine.js";
import { evaluateWatcherCondition, nextWatcherExecution, normalizeWatcherDefinition, watcherPathValue } from "./watcher.js";
import { setSafePathValue } from "./safe-path.js";
import { safeHttpRequest } from "./safe-http.js";
import type { WatcherRecord } from "./types.js";

type ObjectValue = Record<string, unknown>;
type ActionOutcome = { successful: boolean; reason?: string; throttled?: boolean };

export interface WatcherExecutionOptions {
  actionModes?: Record<string, string>;
  alternativeInput?: ObjectValue;
  ignoreCondition?: boolean;
  recordExecution?: boolean;
  simulatedActions?: unknown;
  triggerData?: ObjectValue;
  user?: string;
  nodeId: string;
  reschedule?: boolean;
}

export interface WatcherExecutionResult {
  id: string;
  watch_record: ObjectValue;
  actionOutcomes: Record<string, ActionOutcome>;
  nextRunAt?: number;
}

export async function executeWatcher(
  engine: ElasticsearchEngine,
  stored: WatcherRecord,
  options: WatcherExecutionOptions,
): Promise<WatcherExecutionResult> {
  const now = Date.now();
  const definition = normalizeWatcherDefinition(stored.watch);
  const executionTime = new Date(now).toISOString();
  const trigger = normalizeTriggerData(options.triggerData, executionTime);
  const context: ObjectValue = {
    execution_time: executionTime,
    trigger,
    watch_id: stored.id,
    watch: { id: stored.id, metadata: asObject(definition.metadata) ?? {} },
    payload: {},
  };
  const messages: string[] = [];
  let inputResult: ObjectValue;
  let payload: unknown;
  let inputError: string | undefined;
  try {
    if (options.alternativeInput !== undefined) {
      payload = structuredClone(options.alternativeInput);
      inputResult = { type: "alternative", payload, status: "success" };
    } else {
      const evaluated = await executeInput(engine, asObject(definition.input) ?? {}, context);
      payload = evaluated.payload;
      inputResult = { type: evaluated.type, payload, status: "success" };
    }
    context.payload = payload;
    if (definition.transform !== undefined) {
      payload = await executeTransform(engine, definition.transform, context);
      context.payload = payload;
    }
  } catch (error) {
    inputError = errorMessage(error);
    inputResult = { type: "input", status: "failure", reason: inputError };
  }

  const rawCondition = options.ignoreCondition ? { always: {} } : definition.condition ?? { always: {} };
  const conditionMet = inputError === undefined && evaluateWatcherCondition(rawCondition, context);
  const conditionType = Object.keys(asObject(rawCondition) ?? {})[0] ?? "always";
  const conditionResult: ObjectValue = {
    type: conditionType,
    met: conditionMet,
    status: inputError === undefined ? "success" : "failure",
    ...(inputError ? { reason: inputError } : {}),
  };
  const actionResults: ObjectValue[] = [];
  const actionOutcomes: Record<string, ActionOutcome> = {};
  const actions = asObject(definition.actions) ?? {};
  const executionMode = asObject(options.actionModes) ?? {};
  const throttlePeriod = watcherDurationMilliseconds(definition.throttle_period ?? definition.throttle_period_in_millis) ?? 5_000;

  if (conditionMet) {
    for (const [actionId, rawAction] of Object.entries(actions)) {
      const action = asObject(rawAction) ?? {};
      const actionType = Object.keys(action).find((key) => ACTION_TYPES.has(key));
      if (!actionType) {
        actionResults.push({ id: actionId, status: "failure", reason: "action has no supported action type" });
        actionOutcomes[actionId] = { successful: false, reason: "action has no supported action type" };
        continue;
      }
      const mode = String(executionMode[actionId] ?? "execute");
      if (mode === "skip") {
        actionResults.push({ id: actionId, type: actionType, status: "skipped" });
        continue;
      }
      if (["simulate", "force_simulate"].includes(mode) || isSimulatedAction(options.simulatedActions, actionId)) {
        actionResults.push({ id: actionId, type: actionType, status: "simulated" });
        continue;
      }
      const currentStatus = stored.status.actions[actionId];
      if (mode !== "force_execute" && mode !== "force_simulate" && currentStatus?.ack.state === "acked") {
        actionResults.push({ id: actionId, type: actionType, status: "throttled", reason: "action is acknowledged" });
        actionOutcomes[actionId] = { successful: false, reason: "action is acknowledged", throttled: true };
        continue;
      }
      const actionThrottle = watcherDurationMilliseconds(action.throttle_period ?? action.throttle_period_in_millis) ?? throttlePeriod;
      const lastSuccess = currentStatus?.last_successful_execution?.timestamp;
      if (mode !== "force_execute" && mode !== "force_simulate" && lastSuccess && actionThrottle > 0
        && now - Date.parse(lastSuccess) < actionThrottle) {
        const reason = "action is throttled";
        actionResults.push({ id: actionId, type: actionType, status: "throttled", reason });
        actionOutcomes[actionId] = { successful: false, reason, throttled: true };
        continue;
      }
      const actionContext = { ...context, action_id: actionId };
      try {
        if (action.condition !== undefined && !evaluateWatcherCondition(action.condition, actionContext)) {
          actionResults.push({ id: actionId, type: actionType, status: "condition_not_met" });
          continue;
        }
        let actionPayload = payload;
        if (action.transform !== undefined) actionPayload = await executeTransform(engine, action.transform, { ...actionContext, payload: actionPayload });
        const config = renderWatcherTemplate(asObject(action[actionType]) ?? {}, actionContext) as ObjectValue;
        const response = await executeAction(engine, actionType, config, { ...actionContext, payload: actionPayload });
        actionResults.push({ id: actionId, type: actionType, status: "success", ...(response === undefined ? {} : { response }) });
        actionOutcomes[actionId] = { successful: true };
      } catch (error) {
        const reason = errorMessage(error);
        messages.push(`action [${actionId}] failed: ${reason}`);
        actionResults.push({ id: actionId, type: actionType, status: "failure", reason });
        actionOutcomes[actionId] = { successful: false, reason };
      }
    }
  }

  const executionState = inputError
    ? "failed"
    : !conditionMet
      ? "execution_not_needed"
      : Object.values(actionOutcomes).some((outcome) => !outcome.successful && !outcome.throttled) ? "failed"
        : Object.values(actionOutcomes).some((outcome) => outcome.throttled) ? "throttled" : "executed";
  const nextRunAt = options.reschedule && stored.status.state.active ? nextWatcherExecution(definition, now) : undefined;
  let resultingStatus: ObjectValue = updateLocalStatus(stored.status as unknown as ObjectValue, conditionMet, actionOutcomes, executionState, executionTime);
  const persisted = engine.getWatchers("_all").some((watcher) => watcher.id === stored.id);
  if (options.recordExecution && persisted) {
    const updated = await engine.recordWatcherExecution(stored.id, {
      conditionMet,
      actions: actionOutcomes,
      ...(nextRunAt === undefined ? {} : { nextRunAt }),
      now,
      ...(inputError === undefined ? {} : { failed: true }),
    });
    resultingStatus = updated.status as unknown as ObjectValue;
  }

  const result: ObjectValue = {
    execution_time: executionTime,
    execution_duration: Math.max(0, Date.now() - now),
    input: inputResult,
    condition: conditionResult,
    actions: actionResults,
  };
  const recordId = `${stored.id}_${stored.seq_no}-${executionTime}`;
  const watchRecord: ObjectValue = {
    "@timestamp": executionTime,
    node: options.nodeId,
    state: executionState,
    trigger_event: trigger,
    watch_id: stored.id,
    condition: rawCondition,
    input: definition.input ?? {},
    metadata: definition.metadata ?? {},
    result,
    status: resultingStatus,
    messages,
    ...(options.user ? { user: options.user } : {}),
    ...(inputError ? { exception: { type: "watcher_input_exception", reason: inputError } } : {}),
  };
  const publicWatchRecord = redactWatcherSecrets(watchRecord) as ObjectValue;
  if (options.recordExecution && persisted) await persistWatcherHistory(engine, recordId, publicWatchRecord, now);
  return { id: recordId, watch_record: publicWatchRecord, actionOutcomes, ...(nextRunAt === undefined ? {} : { nextRunAt }) };
}

export function watcherRecordResponse(watcher: WatcherRecord): ObjectValue {
  return {
    found: true,
    _id: watcher.id,
    _seq_no: watcher.seq_no,
    _primary_term: watcher.primary_term,
    _version: watcher.version,
    status: watcher.status,
    watch: redactWatcherSecrets(watcher.watch),
  };
}

export function watcherQueryRecord(watcher: WatcherRecord): ObjectValue {
  return {
    _id: watcher.id,
    watch: redactWatcherSecrets(watcher.watch),
    status: watcher.status,
    _seq_no: watcher.seq_no,
    _primary_term: watcher.primary_term,
  };
}

export function matchesWatcherQuery(watcher: WatcherRecord, queryValue: unknown): boolean {
  const query = asObject(queryValue) ?? { match_all: {} };
  if (Object.hasOwn(query, "match_all")) return true;
  const boolean = asObject(query.bool);
  if (boolean) {
    const must = asQueryClauses(boolean.must);
    const filter = asQueryClauses(boolean.filter);
    const mustNot = asQueryClauses(boolean.must_not);
    const should = asQueryClauses(boolean.should);
    const minimumShouldMatch = Number(boolean.minimum_should_match ?? ((must.length || filter.length) ? 0 : should.length ? 1 : 0));
    return must.every((entry) => matchesWatcherQuery(watcher, entry))
      && filter.every((entry) => matchesWatcherQuery(watcher, entry))
      && mustNot.every((entry) => !matchesWatcherQuery(watcher, entry))
      && should.filter((entry) => matchesWatcherQuery(watcher, entry)).length >= minimumShouldMatch;
  }
  const ids = asObject(query.ids);
  if (ids) return Array.isArray(ids.values) && ids.values.includes(watcher.id);
  for (const operator of ["term", "terms", "match", "match_phrase", "prefix", "wildcard", "exists", "range"]) {
    const definitions = asObject(query[operator]);
    if (!definitions) continue;
    return Object.entries(definitions).every(([field, rawExpected]) => {
      const expected = ["term", "match", "match_phrase", "prefix", "wildcard"].includes(operator)
        ? asObject(rawExpected)?.value ?? rawExpected
        : rawExpected;
      const actual = field === "_id" ? watcher.id : nestedValue({ metadata: watcher.watch.metadata ?? {} }, field);
      if (operator === "exists") return actual !== undefined && actual !== null;
      if (operator === "range") {
        const bounds = asObject(rawExpected) ?? {};
        return Object.entries(bounds).every(([bound, value]) => {
          const order = compareQueryValues(actual, asObject(value)?.value ?? value);
          if (bound === "gt") return order > 0;
          if (bound === "gte") return order >= 0;
          if (bound === "lt") return order < 0;
          if (bound === "lte") return order <= 0;
          return true;
        });
      }
      const actualValues = Array.isArray(actual) ? actual : [actual];
      if (operator === "terms") return Array.isArray(expected) && expected.some((item) => actualValues.some((value) => valuesEqual(value, item)));
      if (operator === "prefix") return actualValues.some((value) => String(value ?? "").startsWith(String(expected)));
      if (operator === "wildcard") return actualValues.some((value) => wildcard(String(expected), String(value ?? "")));
      if (operator === "match" || operator === "match_phrase") {
        return actualValues.some((value) => String(value ?? "").toLowerCase().includes(String(expected).toLowerCase()));
      }
      return actualValues.some((value) => valuesEqual(value, expected));
    });
  }
  return false;
}

function asQueryClauses(value: unknown): unknown[] {
  return value === undefined ? [] : Array.isArray(value) ? value : [value];
}

function valuesEqual(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (left === undefined || left === null || right === undefined || right === null) return false;
  return String(left) === String(right);
}

function compareQueryValues(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (left === undefined || left === null) return -1;
  if (right === undefined || right === null) return 1;
  const leftNumber = typeof left === "number" ? left : typeof left === "string" && left.trim() !== "" ? Number(left) : Number.NaN;
  const rightNumber = typeof right === "number" ? right : typeof right === "string" && right.trim() !== "" ? Number(right) : Number.NaN;
  if (Number.isFinite(leftNumber) && Number.isFinite(rightNumber)) return leftNumber - rightNumber;
  const leftDate = typeof left === "string" ? Date.parse(left) : Number.NaN;
  const rightDate = typeof right === "string" ? Date.parse(right) : Number.NaN;
  if (Number.isFinite(leftDate) && Number.isFinite(rightDate)) return leftDate - rightDate;
  return String(left).localeCompare(String(right));
}

function wildcard(pattern: string, value: string): boolean {
  const source = [...pattern].map((character) => character === "*" ? ".*" : character === "?" ? "." : ".+^${}()|[]\\".includes(character) ? `\\${character}` : character).join("");
  return new RegExp(`^${source}$`).test(value);
}

function nestedValue(value: unknown, path: string): unknown {
  return path.split(".").reduce<unknown>((current, key) => {
    if (Array.isArray(current)) {
      if (/^\d+$/.test(key)) return current[Number(key)];
      return current.map((entry) => asObject(entry)?.[key]).filter((entry) => entry !== undefined);
    }
    return asObject(current)?.[key];
  }, value);
}

function normalizeTriggerData(value: ObjectValue | undefined, timestamp: string): ObjectValue {
  const triggerData = { ...(value ?? {}) };
  const resolveTime = (entry: unknown): string => entry === "now" || entry === undefined ? timestamp : String(entry);
  const triggered = resolveTime(triggerData.triggered_time);
  const scheduled = resolveTime(triggerData.scheduled_time);
  return {
    ...triggerData,
    type: triggerData.type ?? "manual",
    triggered_time: triggered,
    ...(triggerData.scheduled_time === undefined ? {} : { scheduled_time: scheduled }),
    manual: triggerData.manual ?? { schedule: { scheduled_time: scheduled } },
  };
}

async function executeInput(
  engine: ElasticsearchEngine,
  input: ObjectValue,
  context: ObjectValue,
): Promise<{ type: string; payload: unknown }> {
  for (const [type, rawConfig] of Object.entries(input)) {
    const config = asObject(rawConfig) ?? {};
    if (type === "simple") return { type, payload: structuredClone(config.payload ?? {}) };
    if (type === "search") {
      const request = renderWatcherTemplate(asObject(config.request) ?? {}, context) as ObjectValue;
      const indices = request.indices === undefined ? undefined : Array.isArray(request.indices) ? request.indices.join(",") : String(request.indices);
      const body = asObject(request.body) ?? {};
      const response = engine.search(indices, body as Parameters<ElasticsearchEngine["search"]>[1]);
      return { type, payload: extractWatcherResponse(response, config.extract) };
    }
    if (type === "http") {
      const request = renderWatcherTemplate(asObject(config.request) ?? config, context) as ObjectValue;
      const response = await requestWatcherHttp(request, typeof config.response_content_type === "string" ? config.response_content_type : undefined);
      return { type, payload: extractWatcherResponse(response, config.extract) };
    }
    if (type === "chain") {
      const inputs = Array.isArray(asObject(config)?.inputs) ? config.inputs as unknown[] : [];
      const payload: ObjectValue = {};
      for (const entry of inputs) {
        const named = asObject(entry) ?? {};
        const [name, definition] = Object.entries(named)[0] ?? [];
        if (!name) continue;
        const result = await executeInput(engine, asObject(definition) ?? {}, { ...context, payload });
        payload[name] = result.payload;
      }
      return { type, payload };
    }
  }
  throw badRequest("watch input must define one of [simple], [search], [http], or [chain]");
}

async function executeTransform(engine: ElasticsearchEngine, rawTransform: unknown, context: ObjectValue): Promise<unknown> {
  const transform = asObject(rawTransform) ?? {};
  const type = Object.keys(transform).find((key) => ["script", "search"].includes(key));
  if (type === "script") return executeWatcherScript(asObject(transform.script) ?? {}, context);
  if (type === "search") {
    const request = renderWatcherTemplate(asObject(transform.search) ?? {}, context) as ObjectValue;
    const indices = request.indices === undefined ? undefined : Array.isArray(request.indices) ? request.indices.join(",") : String(request.indices);
    return engine.search(indices, (asObject(request.body) ?? {}) as Parameters<ElasticsearchEngine["search"]>[1]);
  }
  return context.payload;
}

async function executeAction(engine: ElasticsearchEngine, type: string, config: ObjectValue, context: ObjectValue): Promise<unknown> {
  if (type === "index") {
    const indexName = String(config.index ?? "");
    if (!indexName) throw badRequest("watch index action requires [index]");
    const source = asObject(context.payload);
    if (!source) throw badRequest("watch index action payload must be an object");
    const document = structuredClone(source);
    if (typeof config.execution_time_field === "string") setNestedValue(document, config.execution_time_field, context.execution_time);
    return engine.indexDocument(indexName, typeof config.doc_id === "string" ? config.doc_id : undefined, document, {
      ...(config.op_type === "create" ? { opType: "create" as const } : { opType: "index" as const }),
    });
  }
  if (type === "logging") {
    const text = renderWatcherTemplate(config.text ?? "", context);
    const level = String(config.level ?? "info").toLowerCase();
    const message = `[watcher:${String(context.watch_id)}:${String(context.action_id)}] ${String(text)}`;
    if (level === "error") console.error(message);
    else if (level === "warn" || level === "warning") console.warn(message);
    else if (level === "debug") console.debug(message);
    else console.info(message);
    return { logged: true };
  }
  if (type === "webhook") {
    const request = renderWatcherTemplate(config, context) as ObjectValue;
    return requestWatcherActionHttp(request);
  }
  if (type === "slack") {
    const request = asObject(config.request) ?? (typeof config.url === "string" ? config : undefined);
    if (!request) throw new Error("Slack requires a configured request URL or account");
    return requestWatcherActionHttp(renderWatcherTemplate(request, context) as ObjectValue);
  }
  if (type === "pagerduty") {
    const request = asObject(config.request) ?? (typeof config.url === "string" ? config : undefined);
    const integrationKey = config.integration_key;
    if (request) return requestWatcherActionHttp(renderWatcherTemplate(request, context) as ObjectValue);
    if (typeof integrationKey === "string" && integrationKey.length > 0) {
      const payload = {
        routing_key: renderWatcherTemplate(integrationKey, context),
        event_action: config.event_action ?? "trigger",
        payload: {
          summary: renderWatcherTemplate(config.description ?? config.summary ?? `Watch ${String(context.watch_id)} triggered`, context),
          source: "elasticsearch-typescript",
          severity: config.severity ?? "error",
        },
      };
      return requestWatcherActionHttp({ url: "https://events.pagerduty.com/v2/enqueue", method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(payload) });
    }
    throw new Error("PagerDuty requires a configured request URL or integration key");
  }
  if (type === "email") throw new Error("email actions require a configured email transport");
  throw new Error(`watch action type [${type}] is not supported`);
}

async function requestWatcherHttp(request: ObjectValue, responseContentType?: string): Promise<ObjectValue> {
  const urlText = typeof request.url === "string"
    ? request.url
    : `${String(request.scheme ?? "http")}://${String(request.host ?? "")}${request.port === undefined ? "" : `:${String(request.port)}`}${String(request.path ?? "/")}`;
  if (!urlText.startsWith("http://") && !urlText.startsWith("https://")) throw badRequest("watch HTTP request requires a valid [url] or [scheme] and [host]");
  const url = new URL(urlText);
  for (const [name, value] of Object.entries(asObject(request.params) ?? {})) url.searchParams.set(name, String(value));
  const headers = new Headers();
  for (const [name, value] of Object.entries(asObject(request.headers) ?? {})) headers.set(name, String(value));
  const auth = asObject(request.auth) ?? {};
  const basic = asObject(auth.basic);
  if (basic && !headers.has("authorization")) {
    headers.set("authorization", `Basic ${Buffer.from(`${String(basic.username ?? "")}:${String(basic.password ?? "")}`).toString("base64")}`);
  }
  const bearer = asObject(auth.bearer);
  if (bearer && !headers.has("authorization")) headers.set("authorization", `Bearer ${String(bearer.token ?? "")}`);
  const method = String(request.method ?? "GET").toUpperCase();
  const body = request.body === undefined ? undefined : String(request.body);
  const timeout = watcherDurationMilliseconds(request.read_timeout ?? request.connection_timeout) ?? 30_000;
  const response = await safeHttpRequest(url, {
    method,
    headers,
    ...(body === undefined || method === "GET" || method === "HEAD" ? {} : { body }),
    signal: AbortSignal.timeout(Math.max(1, Math.min(timeout, 120_000))),
  });
  const text = await response.text();
  const contentType = response.headers.get("content-type") ?? "";
  let parsed: unknown = text;
  if (responseContentType === "text" || responseContentType === "yaml") {
    parsed = text;
  } else if (responseContentType === "json" || contentType.includes("json")) {
    try { parsed = JSON.parse(text) as unknown; } catch { parsed = text; }
  }
  return {
    status: response.status,
    headers: Object.fromEntries(response.headers.entries()),
    body: parsed,
  };
}

async function requestWatcherActionHttp(request: ObjectValue): Promise<ObjectValue> {
  const response = await requestWatcherHttp(request);
  const status = Number(response.status);
  if (status < 200 || status >= 300) throw new Error(`HTTP action returned status [${status}]`);
  return response;
}

function extractWatcherResponse(response: unknown, paths: unknown): unknown {
  if (!Array.isArray(paths) || paths.length === 0) return response;
  const extracted: ObjectValue = {};
  for (const rawPath of paths) {
    if (typeof rawPath !== "string") continue;
    const value = nestedValue(response, rawPath);
    if (value !== undefined) setNestedValue(extracted, rawPath, value);
  }
  return extracted;
}

function renderWatcherTemplate(value: unknown, context: ObjectValue): unknown {
  if (typeof value === "string") {
    return value.replace(/\{\{\s*([^}]+?)\s*\}\}/g, (_match, path: string) => {
      const resolved = watcherPathValue(context, path.trim());
      if (resolved === undefined || resolved === null) return "";
      return typeof resolved === "object" ? JSON.stringify(resolved) : String(resolved);
    });
  }
  if (Array.isArray(value)) return value.map((entry) => renderWatcherTemplate(entry, context));
  const object = asObject(value);
  if (object) return Object.fromEntries(Object.entries(object).map(([key, entry]) => [key, renderWatcherTemplate(entry, context)]));
  return value;
}

function executeWatcherScript(script: ObjectValue, context: ObjectValue): unknown {
  const sourceValue = asObject(script.source);
  const source = String(sourceValue?.source ?? script.source ?? script.id ?? "").trim().replace(/;$/, "");
  const returnMatch = source.match(/^(?:return\s+)?ctx\.payload(?:\.([\w.]+))?$/);
  if (returnMatch) return returnMatch[1] ? nestedValue(context.payload, returnMatch[1]) : structuredClone(context.payload);
  const mapBody = source.match(/^(?:return\s+)?\[([\s\S]*)\]$/)?.[1];
  if (mapBody !== undefined) {
    const result: ObjectValue = {};
    const fieldPattern = /['"]([^'"]+)['"]\s*:\s*ctx\.payload\.([\w.]+)/g;
    for (const match of mapBody.matchAll(fieldPattern)) result[match[1]!] = nestedValue(context.payload, match[2]!);
    if (Object.keys(result).length > 0) return result;
  }
  if (source === "return null" || source === "null") return null;
  throw badRequest("watch script transform uses an unsupported script expression");
}

function isSimulatedAction(value: unknown, actionId: string): boolean {
  const simulated = asObject(value);
  if (!simulated) return false;
  const actions = Array.isArray(simulated.actions) ? simulated.actions : [];
  return actions.includes(actionId) || simulated.use_all === true && asObject(simulated.all)?.actions !== undefined;
}

function updateLocalStatus(
  rawStatus: ObjectValue,
  conditionMet: boolean,
  outcomes: Record<string, ActionOutcome>,
  executionState: string,
  timestamp: string,
): ObjectValue {
  const status = structuredClone(rawStatus);
  const actions = asObject(status.actions) ?? {};
  if (!conditionMet && executionState !== "failed") {
    for (const value of Object.values(actions)) {
      const action = asObject(value);
      if (action) action.ack = { state: "awaits_successful_execution" };
    }
  }
  for (const [id, outcome] of Object.entries(outcomes)) {
    const action = asObject(actions[id]) ?? { ack: { state: "awaits_successful_execution" } };
    if (outcome.throttled) {
      action.last_throttle = { reason: outcome.reason ?? "action is throttled", timestamp };
      actions[id] = action;
      continue;
    }
    action.last_execution = { successful: outcome.successful, timestamp, ...(outcome.reason ? { reason: outcome.reason } : {}) };
    if (outcome.successful) {
      action.last_successful_execution = { successful: true, timestamp };
      if (asObject(action.ack)?.state !== "acked") action.ack = { state: "ackable", timestamp };
    }
    actions[id] = action;
  }
  status.actions = actions;
  status.last_checked = timestamp;
  if (conditionMet) status.last_met_condition = timestamp;
  status.execution_state = executionState;
  return status;
}

function watcherDurationMilliseconds(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  if (typeof value !== "string") return undefined;
  const match = /^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d|w)?\s*$/i.exec(value);
  if (!match) return undefined;
  const unit = (match[2] ?? "ms").toLowerCase();
  const multiplier = unit === "ms" ? 1 : unit === "s" ? 1_000 : unit === "m" ? 60_000 : unit === "h" ? 3_600_000 : unit === "d" ? 86_400_000 : 604_800_000;
  return Number(match[1]) * multiplier;
}

function setNestedValue(target: ObjectValue, path: string, value: unknown): void {
  setSafePathValue(target, path, value);
}

async function persistWatcherHistory(engine: ElasticsearchEngine, id: string, record: ObjectValue, now: number): Promise<void> {
  const date = new Date(now).toISOString().slice(0, 10).replaceAll("-", ".");
  const index = `.watcher-history-13-${date}`;
  let exists = false;
  try {
    exists = engine.listIndices(index).some((entry) => entry.name === index);
  } catch {
    exists = false;
  }
  if (!exists) {
    await engine.createIndex(index, {
      settings: { index: { hidden: true, number_of_replicas: 0 } },
      aliases: { ".watcher-history": {} },
    });
  }
  await engine.indexDocument(index, id, record);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

const ACTION_TYPES = new Set(["index", "logging", "email", "slack", "pagerduty", "webhook"]);

function asObject(value: unknown): ObjectValue | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as ObjectValue : undefined;
}

const WATCHER_SECRET_KEY = /(?:authorization|password|secret|token|credential|api[_-]?key|access[_-]?key|client[_-]?secret|integration[_-]?key|private[_-]?key)/i;

export function redactWatcherSecrets(value: unknown, key = ""): unknown {
  if (WATCHER_SECRET_KEY.test(key)) return "[REDACTED]";
  if (Array.isArray(value)) return value.map((entry) => redactWatcherSecrets(entry, key));
  const object = asObject(value);
  if (object) {
    return Object.fromEntries(Object.entries(object).map(([childKey, child]) =>
      [childKey, redactWatcherSecrets(child, childKey)]));
  }
  if (typeof value === "string" && (key === "url" || key === "uri")) {
    try {
      const url = new URL(value);
      if (url.username) url.username = "[REDACTED]";
      if (url.password) url.password = "[REDACTED]";
      for (const param of [...url.searchParams.keys()]) {
        if (WATCHER_SECRET_KEY.test(param)) url.searchParams.set(param, "[REDACTED]");
      }
      return url.toString();
    } catch {
      return value;
    }
  }
  return value;
}

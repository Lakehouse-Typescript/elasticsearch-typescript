import type { DocumentProcessor } from "./processor.js";
import {
  dotExpanderProcessor, setProcessor, removeProcessor, renameProcessor, appendProcessor,
  convertProcessor, transformString, sortProcessor, gsubProcessor, splitProcessor, joinProcessor,
} from "./field-transforms.js";
import { dissectProcessor, csvProcessor, grokProcessor, kvProcessor, jsonProcessor, dateProcessor } from "./parsing.js";
import {
  uriPartsProcessor, registeredDomainProcessor, communityIdProcessor, networkDirectionProcessor,
} from "./network.js";
import { dateIndexNameProcessor, rerouteProcessor, fingerprintProcessor } from "./routing.js";

// These processors operate on a document without resolving cluster resources.
export const documentProcessors: ReadonlyMap<string, DocumentProcessor> = new Map<string, DocumentProcessor>([
  ["dot_expander", dotExpanderProcessor],
  ["set", setProcessor],
  ["remove", removeProcessor],
  ["rename", renameProcessor],
  ["append", appendProcessor],
  ["convert", convertProcessor],
  ["lowercase", transformString],
  ["uppercase", transformString],
  ["trim", transformString],
  ["urldecode", transformString],
  ["bytes", transformString],
  ["html_strip", transformString],
  ["sort", sortProcessor],
  ["gsub", gsubProcessor],
  ["split", splitProcessor],
  ["join", joinProcessor],
  ["dissect", dissectProcessor],
  ["csv", csvProcessor],
  ["grok", grokProcessor],
  ["kv", kvProcessor],
  ["json", jsonProcessor],
  ["date", dateProcessor],
  ["uri_parts", uriPartsProcessor],
  ["registered_domain", registeredDomainProcessor],
  ["community_id", communityIdProcessor],
  ["network_direction", networkDirectionProcessor],
  ["date_index_name", dateIndexNameProcessor],
  ["reroute", rerouteProcessor],
  ["fingerprint", fingerprintProcessor],
]);

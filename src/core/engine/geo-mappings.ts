import { badRequest } from "../errors.js";
import { parseGeoPoints } from "../geo.js";
import {
  parseCartesianPoints, parseCartesianShape, parseGeoShape, parseGeoShapeOrientation,
} from "../geo-shape.js";
import type { DocumentSource } from "../types.js";
import { getFieldValue } from "./fields.js";

export function validateGeoPointMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "geo_point") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        const ignoreMalformed = fieldMapping.ignore_malformed === true;
        try {
          parseGeoPoints(value, {
            coerce: ignoreMalformed,
            ignoreMalformed,
            ignoreZ: fieldMapping.ignore_z_value !== false,
          });
        } catch (error) {
          throw badRequest(`field [${path}] contains an invalid geo_point: ${error instanceof Error ? error.message : String(error)}`);
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

export function validateGeoShapeMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "geo_shape") {
        try {
          parseGeoShapeOrientation(fieldMapping.orientation);
        } catch (error) {
          throw badRequest(`field [${path}] has an invalid geo_shape orientation: ${error instanceof Error ? error.message : String(error)}`);
        }
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        try {
          parseGeoShape(value, {
            coerce: fieldMapping.coerce === true,
            ignoreZ: fieldMapping.ignore_z_value !== false,
            orientation: fieldMapping.orientation,
          });
        } catch (error) {
          if (fieldMapping.ignore_malformed === true) continue;
          throw badRequest(`field [${path}] contains an invalid geo_shape: ${error instanceof Error ? error.message : String(error)}`);
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

export function validateCartesianPointMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "point") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        try {
          parseCartesianPoints(value, {
            ignoreMalformed: fieldMapping.ignore_malformed === true,
            ignoreZ: fieldMapping.ignore_z_value !== false,
          });
        } catch (error) {
          throw badRequest(`field [${path}] contains an invalid cartesian_point: ${error instanceof Error ? error.message : String(error)}`);
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

export function validateCartesianShapeMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "shape") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        try {
          parseCartesianShape(value, {
            coerce: fieldMapping.coerce === true,
            ignoreZ: fieldMapping.ignore_z_value !== false,
          });
        } catch (error) {
          if (fieldMapping.ignore_malformed !== true) {
            throw badRequest(`field [${path}] contains an invalid cartesian_shape: ${error instanceof Error ? error.message : String(error)}`);
          }
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

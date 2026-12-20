function settingValue(settings: Record<string, unknown>, name: string): unknown {
  const flat = settings[`index.${name}`] ?? settings[name];
  const indexSettings = settings.index;
  if (indexSettings !== null && typeof indexSettings === "object" && !Array.isArray(indexSettings)) {
    return flat ?? (indexSettings as Record<string, unknown>)[name];
  }
  return flat;
}

export function effectiveIndexReplicaCount(settings: Record<string, unknown>, dataNodeCount: number): number {
  const autoExpand = settingValue(settings, "auto_expand_replicas");
  if (typeof autoExpand === "string" && autoExpand !== "false") {
    const match = /^(\d+)-(\d+|all)$/.exec(autoExpand.trim());
    if (match) {
      const minimum = Number(match[1]);
      const maximum = match[2] === "all" ? Number.POSITIVE_INFINITY : Number(match[2]);
      if (Number.isSafeInteger(minimum) && (match[2] === "all" || Number.isSafeInteger(maximum)) && minimum <= maximum) {
        const availableReplicas = Math.max(0, Math.floor(Number.isFinite(dataNodeCount) ? dataNodeCount : 0) - 1);
        return Math.min(maximum, Math.max(minimum, availableReplicas));
      }
    }
  }

  const configured = Number(settingValue(settings, "number_of_replicas") ?? 1);
  return Number.isSafeInteger(configured) && configured > 0 ? configured : 0;
}

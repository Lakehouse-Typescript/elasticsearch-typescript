import assert from "node:assert/strict";
import test from "node:test";

import {
  allocationRecoveryLimits,
  NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING,
  NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING,
  NODE_CONCURRENT_RECOVERIES_SETTING,
  NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING,
  recoveryLimitAllows,
  validateAllocationRecoveryLimit,
} from "../dist/core/allocation-recovery.js";

test("recovery caps follow Elasticsearch defaults and dynamic inheritance", () => {
  assert.deepEqual(allocationRecoveryLimits(), { initialPrimaries: 4, incoming: 2, outgoing: 2 });
  assert.deepEqual(allocationRecoveryLimits({
    cluster: { routing: { allocation: {
      node_concurrent_recoveries: 5,
      node_initial_primaries_recoveries: 3,
      node_concurrent_incoming_recoveries: 1,
    } } },
  }), { initialPrimaries: 3, incoming: 1, outgoing: 5 });
  assert.deepEqual(allocationRecoveryLimits({
    [NODE_CONCURRENT_RECOVERIES_SETTING]: 6,
    [NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING]: 2,
    [NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING]: 3,
    [NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING]: 0,
  }), { initialPrimaries: 0, incoming: 2, outgoing: 3 });
});

test("recovery caps accept zero and reject negative or fractional values", () => {
  assert.equal(validateAllocationRecoveryLimit("0", NODE_CONCURRENT_RECOVERIES_SETTING), 0);
  assert.equal(recoveryLimitAllows(2, 1), true);
  assert.equal(recoveryLimitAllows(2, 2), false);
  assert.throws(() => validateAllocationRecoveryLimit(-1, NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING), /greater than or equal to \[0\]/);
  assert.throws(() => validateAllocationRecoveryLimit(1.5, NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING), /greater than or equal to \[0\]/);
});

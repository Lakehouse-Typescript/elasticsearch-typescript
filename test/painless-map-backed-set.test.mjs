import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless Collections.newSetFromMap keeps a live set view over its map", () => {
  assert.equal(
    executePainlessScript("def backing = new LinkedHashMap(); def set = Collections.newSetFromMap(backing); def first = set.add('alpha'); def duplicate = set.add('alpha'); backing.put('beta', false); def present = set.contains('beta'); def removed = set.remove('alpha'); return [first, duplicate, present, removed, set.size(), backing.get('alpha'), backing.get('beta'), set.toArray()];"),
    "[true, false, true, true, 1, null, false, [beta]]",
  );
  assert.equal(
    executePainlessScript("def backing = new LinkedHashMap(); def set = Collections.newSetFromMap(backing); set.addAll(['one', 'two', 'three']); def iterator = set.iterator(); def first = iterator.next(); iterator.remove(); return [first, set.toArray(), backing.size()];"),
    "[one, [two, three], 2]",
  );
});

test("Painless map-backed sets remain live through unmodifiable wrappers", () => {
  assert.equal(
    executePainlessScript("def backing = new HashMap(); def set = Collections.newSetFromMap(backing); def view = Collections.unmodifiableSet(set); backing.put('external', true); return [view.contains('external'), view.size(), new HashSet(view).size()];"),
    "[true, 1, 1]",
  );
  assert.equal(
    executePainlessScript("def backing = new HashMap(); def set = Collections.newSetFromMap(backing); def view = Collections.unmodifiableCollection(set); backing.put('external', true); return [view.contains('external'), view.size()];"),
    "[true, 1]",
  );
  assert.throws(() => executePainlessScript("def set = Collections.newSetFromMap(new HashMap()); Collections.unmodifiableSet(set).add('blocked'); return 0;"), /unmodifiable set/u);
});

test("Painless Collections.newSetFromMap rejects non-empty maps", () => {
  assert.throws(
    () => executePainlessScript("Collections.newSetFromMap(['existing': true]); return 0;"),
    /IllegalArgumentException.*map must be empty/u,
  );
});

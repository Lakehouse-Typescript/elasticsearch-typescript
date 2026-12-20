import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless lists support indexed insertion and collection bulk operations", () => {
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 3]); list.add(1, 2); list.addAll(3, [4, 5]); return list;"),
    "[1, 2, 3, 4, 5]",
  );
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 2, 3]); def all = list.containsAll([1, 3]); def removed = list.removeAll([2]); return all && removed && list.lastIndexOf(3) == 1;"),
    "true",
  );
  assert.equal(executePainlessScript("def list = new ArrayList([1, 2, 3]); return list.remove(1) + list.size();"), "4");
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 3]); def changed = list.retainAll([1, 3]); return changed && list.size() == 2 && list[1] == 3;"),
    "true",
  );
  assert.equal(executePainlessScript("def list = new ArrayList([1, [2, 3]]); return !list.contains('1') && list.contains([2, 3]);"), "true");
});

test("Painless subList views share element updates with their backing lists", () => {
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 3, 4]); def view = list.subList(1, 3); view.set(0, 8); list[2] = 9; return [view.toArray(), list];"),
    "[[8, 9], [1, 8, 9, 4]]",
  );
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 3, 4]); def view = list.subList(1, 3); return view == [2, 3] && view.containsAll([2, 3]);"),
    "true",
  );
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 3]); def view = list.subList(1, 3); return [new ArrayList(view), new HashSet(view).size()];"),
    "[[2, 3], 2]",
  );
});

test("Painless subList structural changes update the backing list and nested views", () => {
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 3, 4]); def view = list.subList(1, 3); def inner = view.subList(1, 2); inner.add(1, 9); inner.remove(0); return [list, view, inner];"),
    "[[1, 2, 9, 4], [2, 9], [9]]",
  );
  assert.equal(executePainlessScript("def list = new ArrayList([1, 2, 3, 4, 5]); list.subList(1, 4).clear(); return list;"), "[1, 5]");
  assert.equal(executePainlessScript("def list = new ArrayList([1, 2, 3, 4]); list.addAll(list.subList(1, 3)); return list;"), "[1, 2, 3, 4, 2, 3]");
});

test("Painless subList supports iteration and validates range bounds", () => {
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 3, 4]); def total = 0; for (int value : list.subList(1, 3)) { total += value; } return total;"),
    "5",
  );
  assert.throws(() => executePainlessScript("def list = new ArrayList([1, 2, 3]); return list.subList(2, 1);"), /subList range/u);
});

test("Painless Collections helpers reorder, search, and update lists", () => {
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 3, 2]); Collections.reverse(list); Collections.rotate(list, 1); Collections.swap(list, 0, 3); return list;"),
    "[2, 2, 3, 1]",
  );
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 3, 5, 7]); def result = Collections.binarySearch(list, 4); Collections.copy(list.subList(1, 3), [8, 9]); Collections.fill(list.subList(0, 2), 6); def changed = Collections.replaceAll(list, 6, 2); Collections.sort(list); return [result, changed, list];"),
    "[-3, true, [2, 2, 7, 9]]",
  );
  assert.equal(
    executePainlessScript("def list = new ArrayList([4, 1, 3, 2]); Collections.sort(list, (left, right) -> left - right); Collections.sort(list, Collections.reverseOrder()); return [list, Collections.binarySearch(list, 2, Collections.reverseOrder())];"),
    "[[4, 3, 2, 1], 2]",
  );
});

test("Painless Comparator factories compose key, primitive, null, and reverse ordering", () => {
  assert.equal(
    executePainlessScript("def values = new ArrayList(['bbb', 'a', 'cc']); Collections.sort(values, Comparator.comparingInt(String::length)); return [values, Comparator.naturalOrder().compare(2, 3), Comparator.reverseOrder().compare(2, 3), Comparator.naturalOrder().equals(Comparator.naturalOrder()), Comparator.naturalOrder().reversed().equals(Comparator.reverseOrder())];"),
    "[[a, cc, bbb], -1, 1, true, true]",
  );
  const comparatorRecords = [{ id: 4n, name: "a" }, { id: 2n, name: "z" }];
  assert.equal(
    executePainlessScript("def byName = Comparator.comparing(value -> value.name, Comparator.reverseOrder()); def byId = Comparator.comparingLong(value -> value.id); def byNameNatural = Comparator.comparing(value -> value.name); def reverseFactory = Comparator::reverseOrder; return [byName.compare(params.a, params.z), byId.compare(params.a, params.z), byNameNatural.compare(params.a, params.z), Comparator.nullsFirst(null).thenComparing(Comparator.naturalOrder()).compare(1, 2), reverseFactory().compare(1, 2)];", {
      params: { a: comparatorRecords[0], z: comparatorRecords[1] },
    }),
    "[25, 1, -25, -1, 1]",
  );
  const records = [{ score: 2, name: "b" }, { score: 1, name: "a" }, { score: 1, name: "z" }];
  assert.equal(
    executePainlessScript("def values = params.values; def comparator = Comparator.comparingInt(value -> value.score).thenComparing(value -> value.name, Comparator.reverseOrder()); Collections.sort(values, comparator); return [values, comparator.compare(params.z, params.a)];", {
      params: { values: records, z: records[2], a: records[1] },
    }),
    "[[{score=1, name=z}, {score=1, name=a}, {score=2, name=b}], -25]",
  );
  assert.equal(
    executePainlessScript("def values = new ArrayList([3, null, 1]); Collections.sort(values, Comparator.nullsFirst(Comparator.naturalOrder())); def tail = new ArrayList([3, 1, 2, null]); Collections.sort(tail, Comparator.nullsLast(null)); return [values, tail, Comparator.nullsFirst(null).compare(null, 1), Comparator.nullsLast(null).compare(1, null)];"),
    "[[null, 1, 3], [3, 1, 2, null], -1, -1]",
  );
  const measurements = [
    { id: 2n, measure: 1.5 },
    { id: 1n, measure: -0 },
    { id: 3n, measure: 0 },
  ];
  assert.equal(
    executePainlessScript("def values = params.values; Collections.sort(values, Comparator.comparingDouble(row -> row.measure).thenComparingLong(row -> row.id)); return [values, Comparator.comparingDouble(value -> value).compare(-0.0, 0.0), Comparator.comparingDouble(value -> value).compare(params.nan, 1.0)];", {
      params: { values: measurements, nan: Number.NaN },
    }),
    "[[{id=1, measure=0}, {id=3, measure=0}, {id=2, measure=1.5}], -1, 1]",
  );
  assert.equal(
    executePainlessScript("def values = new ArrayList([1, 3, 2]); return [values.stream().sorted(Comparator.reverseOrder()).toArray(), Collections.binarySearch(new ArrayList([3, 2, 1]), 2, Comparator.reverseOrder())];"),
    "[[3, 2, 1], 1]",
  );
  assert.equal(executePainlessScript("def values = new ArrayList([3, 1, 2]); values.sort(Comparator.reverseOrder()); return values;"), "[3, 2, 1]");
});

test("Painless Collections helpers compare collection values and locate sublists", () => {
  assert.equal(
    executePainlessScript("def values = [[1, 2], [1, 2], [3]]; return [Collections.frequency(values, [1, 2]), Collections.disjoint(values, [[4]]), Collections.indexOfSubList([1, 2, 1, 2], [1, 2]), Collections.lastIndexOfSubList([1, 2, 1, 2], [1, 2]), Collections.min(['z', 'a']), Collections.max(['z', 'a'])];"),
    "[2, true, 0, 2, a, z]",
  );
});

test("Painless Collections read-only list factories preserve list behavior", () => {
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2]); def view = Collections.unmodifiableList(list); list[0] = 8; return [view, Collections.nCopies(2, 'x'), Collections.EMPTY_LIST, Collections.EMPTY_MAP.size(), Collections.singletonMap('k', 1).get('k'), Collections.emptySet().size()];"),
    "[[8, 2], [x, x], [], 0, 1, 0]",
  );
  assert.throws(() => executePainlessScript("Collections.EMPTY_LIST.add(1); return 0;"), /unmodifiable list/u);
  assert.throws(() => executePainlessScript("Collections.emptyMap().put('a', 1); return 0;"), /unmodifiable map/u);
  assert.throws(() => executePainlessScript("Collections.singleton(1).add(2); return 0;"), /unmodifiable set/u);
});

test("Painless Collections.asLifoQueue is a live stack-ordered view over a deque", () => {
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque([1, 2]); def queue = Collections.asLifoQueue(deque); def added = queue.add(3); def offered = queue.offer(4); def removed = queue.remove(); def values = queue.toArray(); def total = 0; for (int value : queue) { total += value; } return [added, offered, removed, values, deque.toArray(), total];"),
    "[true, true, 4, [3, 1, 2], [3, 1, 2], 6]",
  );
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque([1, 2]); def queue = Collections.asLifoQueue(deque); def added = Collections.addAll(queue, new Object[] {4, 5}); deque.push(6); def removed = queue.remove(4); return [added, queue.peek(), queue.toArray(), removed, Collections.frequency(queue, 5)];"),
    "[true, 6, [6, 5, 1, 2], true, 1]",
  );
  assert.throws(() => executePainlessScript("Collections.asLifoQueue(null); return 0;"), /NullPointerException/u);
  assert.throws(() => executePainlessScript("Collections.asLifoQueue(new ArrayList()); return 0;"), /requires a Deque/u);
});

test("Painless Collections unmodifiable map and set views stay live and reject writes", () => {
  assert.equal(
    executePainlessScript("def backing = ['a': 1]; def view = Collections.unmodifiableMap(backing); backing['b'] = 2; return [view.get('b'), view.b, view.size(), view];"),
    "[2, 2, 2, {a=1, b=2}]",
  );
  assert.equal(
    executePainlessScript("def backing = new HashSet([1, 2]); def view = Collections.unmodifiableSet(backing); backing.add(3); def total = 0; for (int value : view) { total += value; } return [view.size(), view.contains(3), total, view == new HashSet([1, 2, 3])];"),
    "[3, true, 6, true]",
  );
  assert.equal(
    executePainlessScript("def backing = new HashSet([1, 2]); def view = Collections.unmodifiableCollection(backing); backing.add(3); return [view.size(), new HashSet(view).size()];"),
    "[3, 3]",
  );
  assert.equal(executePainlessScript("def view = Collections.unmodifiableMap(['a': 1]); return view == ['a': 1] && 'a' in view;"), "true");
  assert.equal(executePainlessScript("def left = Collections.unmodifiableSet(new HashSet([1, 2])); def right = Collections.unmodifiableSet(new HashSet([2, 1])); return left == right;"), "true");
  const structuredKey = [1, 2];
  const keyedMap = new Map([[structuredKey, "value"]]);
  assert.equal(executePainlessScript("return Collections.unmodifiableMap(params.map).get([1, 2]);", { params: { map: keyedMap } }), "value");
  assert.throws(() => executePainlessScript("def view = Collections.unmodifiableMap(['a': 1]); view.put('b', 2); return view;"), /unmodifiable map/u);
  assert.throws(() => executePainlessScript("def view = Collections.unmodifiableMap(['a': 1]); view['a'] = 2; return view;"), /unmodifiable map/u);
  assert.throws(() => executePainlessScript("def view = Collections.unmodifiableMap(['a': 1]); view.a = 2; return view;"), /unmodifiable map/u);
  assert.throws(() => executePainlessScript("def view = Collections.unmodifiableSet(new HashSet([1])); view.add(2); return view;"), /unmodifiable set/u);
});

test("Painless iterators support traversal and removal from backing collections", () => {
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 2, 3]); def iterator = list.iterator(); def first = iterator.next(); iterator.remove(); def next = iterator.next(); return [first, list, next, iterator.hasNext()];"),
    "[1, [2, 3], 2, true]",
  );
  assert.equal(
    executePainlessScript("def set = new HashSet([1, 2, 3]); def iterator = set.iterator(); iterator.next(); iterator.remove(); return set.size();"),
    "2",
  );
  assert.equal(
    executePainlessScript("def list = new ArrayList([1, 3]); def iterator = list.listIterator(1); iterator.add(2); def value = iterator.next(); iterator.set(4); return [list, value, iterator.nextIndex(), iterator.previousIndex(), iterator.hasPrevious()];"),
    "[[1, 2, 4], 3, 3, 2, true]",
  );
  assert.equal(
    executePainlessScript("def iterator = new ArrayList([1, 2, 3]).iterator(); def seen = new ArrayList(); iterator.forEachRemaining(value -> seen.add(value)); return [seen, iterator.hasNext()];"),
    "[[1, 2, 3], false]",
  );
  assert.throws(() => executePainlessScript("def iterator = new ArrayList([1]).iterator(); iterator.remove(); return 0;"), /IllegalStateException/u);
  assert.throws(() => executePainlessScript("def list = new ArrayList([1, 2]); def iterator = list.iterator(); iterator.hasNext(); list.add(3); iterator.next(); return 0;"), /ConcurrentModificationException/u);
  assert.throws(() => executePainlessScript("def list = new ArrayList([1, 2]); def iterator = list.listIterator(); iterator.next(); list.subList(0, 1).clear(); iterator.set(4); return 0;"), /ConcurrentModificationException/u);
  assert.equal(executePainlessScript("def iterator = new ArrayList([1]).iterator(); return iterator.index;"), "null");
  assert.throws(() => executePainlessScript("def iterator = new ArrayList([1]).iterator(); iterator.index = 0; return 0;"), /iterator state cannot be changed/u);
});

test("Painless Collections iterator and enumeration factories drain remaining values", () => {
  assert.equal(
    executePainlessScript("def enumeration = Collections.enumeration([2, 3, 4]); def first = enumeration.nextElement(); return [first, enumeration.hasMoreElements(), Collections.list(enumeration)];"),
    "[2, true, [3, 4]]",
  );
  assert.equal(
    executePainlessScript("def iterator = Collections.emptyIterator(); def enumeration = Collections.emptyEnumeration(); def listIterator = Collections.emptyListIterator(); return [iterator.hasNext(), enumeration.hasMoreElements(), listIterator.hasPrevious(), listIterator.nextIndex(), listIterator.previousIndex()];"),
    "[false, false, false, 0, -1]",
  );
  assert.throws(() => executePainlessScript("Collections.emptyIterator().next(); return 0;"), /NoSuchElementException/u);
});

test("Painless sets return change results and implement collection bulk operations", () => {
  assert.equal(
    executePainlessScript("def set = new HashSet([1, 2]); def first = set.add(3); def duplicate = set.add(3); def added = set.addAll([3, 4]); def removed = set.removeAll([1]); def retained = set.retainAll([2, 4]); return [first, duplicate, added, removed, retained, set.toArray()];"),
    "[true, false, true, true, true, [2, 4]]",
  );
  assert.equal(executePainlessScript("def set = new HashSet([2, 4]); return set.containsAll([2, 4]);"), "true");
  assert.equal(executePainlessScript("def set = new HashSet([[2, 3], [2, 3]]); return set.size();"), "1");
});

test("Painless maps support defaults, bulk writes, and conditional updates", () => {
  assert.equal(
    executePainlessScript("def map = ['a': 2, 'nullable': null]; map.putAll(['b': 3]); def prior = map.putIfAbsent('a', 9); def inserted = map.putIfAbsent('c', 4); def defaulted = map.getOrDefault('missing', 7); def removed = map.remove('b', 4); def replaced = map.replace('a', 2, 5); return [prior, inserted, defaulted, removed, replaced, map.get('a'), map.size()];"),
    "[2, null, 7, false, true, 5, 4]",
  );
  assert.equal(executePainlessScript("def map = ['a': 1]; return !map.containsValue('1') && !map.replace('a', '1', 2) && map.get('a') == 1;"), "true");
});

test("Painless map compute and merge methods follow null-removal rules", () => {
  assert.equal(
    executePainlessScript("def map = new HashMap(); def created = map.computeIfAbsent('a', key -> 2); def existing = map.computeIfAbsent('a', key -> 9); def updated = map.computeIfPresent('a', (key, value) -> value + 3); def computed = map.compute('b', (key, value) -> 8); def missing = map.compute('missing', (key, value) -> value == null ? 9 : 0); def merged = map.merge('a', 4, (left, right) -> left + right); return [created, existing, updated, computed, missing, merged, map.size()];"),
    "[2, 2, 5, 8, 9, 9, 3]",
  );
  assert.equal(
    executePainlessScript("def map = ['a': 1, 'b': 2]; map.compute('a', (key, value) -> null); map.merge('b', 3, (left, right) -> null); return map.isEmpty();"),
    "true",
  );
  assert.equal(
    executePainlessScript("def map = ['nullable': null]; map.computeIfAbsent('nullable', key -> null); return map.containsKey('nullable');"),
    "true",
  );
});

test("Painless map default methods also work for native Map values", () => {
  const map = new Map([["existing", null]]);
  assert.equal(
    executePainlessScript("params.map.computeIfAbsent('existing', key -> 6); params.map.merge('existing', 2, (left, right) -> left + right); return params.map.getOrDefault('missing', 9);", {
      params: { map },
    }),
    "9",
  );
  assert.equal(map.get("existing"), 8);

  const structuredKey = [1, 2];
  const keyedMap = new Map([[structuredKey, "value"]]);
  assert.equal(executePainlessScript("return params.map.get([1, 2]);", { params: { map: keyedMap } }), "value");
});

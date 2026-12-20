import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless list streams share lazy stream operations and bind when traversal starts", () => {
  assert.equal(
    executePainlessScript("def values = new ArrayList([3, 1, 2, 2]); def stream = values.stream().filter(value -> value > 1).map(value -> value * 2); values.add(4); return stream.distinct().sorted().toArray();"),
    "[4, 6, 8]",
  );
  assert.equal(
    executePainlessScript("def values = new ArrayList([4, 2, 3]); return values.stream().min((left, right) -> left - right).get();"),
    "2",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([4, 1, 3, 2]).stream().sorted((left, right) -> right - left).toArray();"),
    "[4, 3, 2, 1]",
  );
});

test("Painless streams support peeking and primitive mapping operations", () => {
  assert.equal(
    executePainlessScript("def seen = new ArrayList(); def total = new ArrayList([1, 2, 3]).stream().peek(value -> seen.add(value)).mapToInt(value -> value * 2).sum(); return [total, seen];"),
    "[12, [1, 2, 3]]",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().mapToLong(value -> value).sum();"),
    "6",
  );
});

test("Painless streams flatten mapped streams and support sequential collectors", () => {
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2]).stream().flatMap(value -> [value, value + 10].stream()).toArray();"),
    "[1, 11, 2, 12]",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().reduce(0, (total, value) -> total + value, (left, right) -> left + right);"),
    "6",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().collect(() -> new ArrayList(), (values, value) -> values.add(value), (left, right) -> left.addAll(right));"),
    "[1, 2, 3]",
  );
});

test("Painless stream collectors cover collections, aggregation, grouping, and maps", () => {
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().collect(Collectors.toList());"),
    "[1, 2, 3]",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([2, 1, 2]).stream().collect(Collectors.toSet());"),
    "[2, 1]",
  );
  assert.equal(
    executePainlessScript("return new ArrayList(['a', 'b', 'c']).stream().collect(Collectors.toCollection(ArrayList::new));"),
    "[a, b, c]",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().collect(Collectors.joining(',', '[', ']'));"),
    "[1,2,3]",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3, 4]).stream().collect(Collectors.summingInt(value -> value));"),
    "10",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3, 4]).stream().collect(Collectors.groupingBy(value -> value % 2));"),
    "{1=[1, 3], 0=[2, 4]}",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3, 4]).stream().collect(Collectors.groupingBy(value -> value % 2, Collectors.counting()));"),
    "{1=2, 0=2}",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().collect(Collectors.partitioningBy(value -> value > 1));"),
    "{false=[1], true=[2, 3]}",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().collect(Collectors.mapping(value -> value * 2, Collectors.toList()));"),
    "[2, 4, 6]",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().collect(Collectors.collectingAndThen(Collectors.toList(), values -> values.size()));"),
    "3",
  );
  assert.equal(
    executePainlessScript("def stats = new ArrayList([1, 2, 3]).stream().collect(Collectors.summarizingInt(value -> value)); return [stats.getCount(), stats.getSum(), stats.getMin(), stats.getMax(), stats.getAverage()];"),
    "[3, 6, 1, 3, 2]",
  );
  assert.equal(
    executePainlessScript("def stats = new ArrayList([1, 2, 3]).stream().collect(Collectors.summarizingLong(value -> value)); return [stats.getCount(), stats.getSum(), stats.getMin(), stats.getMax(), stats.getAverage()];"),
    "[3, 6, 1, 3, 2]",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().collect(Collectors.reducing(0, value -> value, (total, value) -> total + value));"),
    "6",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([4, 2, 3]).stream().collect(Collectors.minBy((left, right) -> left - right)).get();"),
    "2",
  );
  assert.equal(
    executePainlessScript("return new ArrayList([1, 2, 3]).stream().collect(Collectors.toMap(value -> value % 2, value -> value, (left, right) -> left + right));"),
    "{1=4, 0=2}",
  );
  assert.throws(
    () => executePainlessScript("return new ArrayList([1, 3]).stream().collect(Collectors.toMap(value -> value % 2, value -> value));"),
    /duplicate key/u,
  );
});

test("Painless Collector.of applies its accumulator and finisher", () => {
  assert.equal(
    executePainlessScript("def collector = Collector.of(() -> new ArrayList(), (values, value) -> values.add(value), (left, right) -> left.addAll(right), values -> values.size()); return new ArrayList([3, 4, 5]).stream().collect(collector);"),
    "3",
  );
});

test("Painless Collector.of supports identity finish overloads", () => {
  assert.equal(
    executePainlessScript("def collector = Collector.of(() -> new ArrayList(), (values, value) -> values.add(value), (left, right) -> left.addAll(right)); def finisher = collector.finisher(); return [new ArrayList([3, 4, 5]).stream().collect(collector), finisher(9)];"),
    "[[3, 4, 5], 9]",
  );
  assert.equal(
    executePainlessScript("def collector = Collector.of(() -> new ArrayList(), (values, value) -> values.add(value), (left, right) -> left.addAll(right), new Object[] {}); return new ArrayList([1, 2]).stream().collect(collector);"),
    "[1, 2]",
  );
});

test("Painless collectors expose characteristics and functional accessors", () => {
  assert.equal(
    executePainlessScript("return [Collectors.toList().characteristics().contains(Collector.Characteristics.IDENTITY_FINISH), Collectors.toSet().characteristics().contains(Collector.Characteristics.UNORDERED), Collector.Characteristics.values(), Collector.Characteristics.valueOf('CONCURRENT')];"),
    "[true, true, [CONCURRENT, IDENTITY_FINISH, UNORDERED], CONCURRENT]",
  );
  assert.equal(
    executePainlessScript("def collector = Collectors.toList(); def accumulator = collector.supplier().get(); collector.accumulator().accept(accumulator, 4); collector.accumulator().accept(accumulator, 5); return collector.finisher().apply(accumulator);"),
    "[4, 5]",
  );
  assert.equal(
    executePainlessScript("def collector = Collector.of(() -> new ArrayList(), (values, value) -> values.add(value), (left, right) -> left.addAll(right), values -> values.size()); def accumulator = collector.supplier().get(); collector.accumulator().accept(accumulator, 7); return collector.finisher().apply(accumulator);"),
    "1",
  );
  assert.equal(
    executePainlessScript("def collector = Collector.of(() -> new ArrayList(), (values, value) -> values.add(value), (left, right) -> left.addAll(right), new Object[] {Collector.Characteristics.IDENTITY_FINISH}); return collector.characteristics().contains(Collector.Characteristics.IDENTITY_FINISH);"),
    "true",
  );
  assert.throws(
    () => executePainlessScript("Collectors.toList().characteristics().add(Collector.Characteristics.UNORDERED); return 0;"),
    /unmodifiable set/u,
  );
});

test("Painless stream iterators consume the stream and preserve element order", () => {
  assert.equal(
    executePainlessScript("def iterator = new ArrayList([2, 3]).stream().iterator(); return [iterator.next(), iterator.hasNext(), iterator.next(), iterator.hasNext()];"),
    "[2, true, 3, false]",
  );
  assert.throws(() => executePainlessScript("return new ArrayList([2, 3]).stream().min();"), /requires a comparator/u);
  assert.equal(
    executePainlessScript("def sizes = new ArrayList(); def values = Stream.of('a', 'b').toArray(size -> { sizes.add(size); return new Object[] {null, null}; }); return [sizes, values];"),
    "[[2], [a, b]]",
  );
  assert.throws(() => executePainlessScript("return IntStream.of(1, 2).toArray(size -> new Object[] {null, null});"), /does not accept an array generator/u);
});

test("Painless stream iterators bind collection sources when traversal starts", () => {
  assert.equal(
    executePainlessScript("def values = new ArrayList([1, 2]); def iterator = values.stream().iterator(); values.add(3); return [iterator.next(), iterator.next(), iterator.next(), iterator.hasNext()];"),
    "[1, 2, 3, false]",
  );
  assert.throws(
    () => executePainlessScript("def values = new ArrayList([1, 2]); def iterator = values.stream().iterator(); values.add(3); iterator.next(); values.add(4); iterator.next(); return 0;"),
    /ConcurrentModificationException/u,
  );
});

test("Painless stream factories create object and primitive streams", () => {
  assert.equal(executePainlessScript("return Stream.of(1, 2, 3).mapToInt(value -> value).sum();"), "6");
  assert.equal(executePainlessScript("return IntStream.range(1, 5).boxed().toArray();"), "[1, 2, 3, 4]");
  assert.equal(executePainlessScript("return IntStream.rangeClosed(2, 4).sum();"), "9");
  assert.equal(executePainlessScript("return LongStream.rangeClosed(2L, 4L).sum();"), "9");
  assert.equal(executePainlessScript("return DoubleStream.of(0.5, 1.5).sum();"), "2");
  assert.equal(executePainlessScript("return Stream.empty().count();"), "0");
});

test("Painless stream builders and concat preserve one-shot ordering", () => {
  assert.equal(executePainlessScript("return Stream.builder().add('a').add('b').build().toArray();"), "[a, b]");
  assert.equal(executePainlessScript("return IntStream.builder().add(2).add(3).build().sum();"), "5");
  assert.equal(
    executePainlessScript("return Stream.concat(Stream.of(1, 2).filter(value -> value > 0), Stream.of(3)).toArray();"),
    "[1, 2, 3]",
  );
  assert.equal(executePainlessScript("return IntStream.concat(IntStream.range(1, 3), IntStream.of(3, 4)).sum();"), "10");
  assert.throws(
    () => executePainlessScript("def source = Stream.of(1); Stream.concat(source, Stream.of(2)); source.count(); return 0;"),
    /already been operated upon/u,
  );
  assert.throws(
    () => executePainlessScript("def builder = Stream.builder(); builder.build(); builder.add(1); return 0;"),
    /already been built/u,
  );
});

test("Painless stream spliterators expose sizes, characteristics, splitting, and late binding", () => {
  assert.equal(
    executePainlessScript("def values = new ArrayList([1, 2]); def spliterator = values.stream().spliterator(); values.add(3); def seen = new ArrayList(); spliterator.forEachRemaining(value -> seen.add(value)); return seen;"),
    "[1, 2, 3]",
  );
  assert.equal(
    executePainlessScript("def spliterator = IntStream.range(1, 7).spliterator(); def first = spliterator.trySplit(); def left = new ArrayList(); def right = new ArrayList(); first.forEachRemaining(value -> left.add(value)); spliterator.forEachRemaining(value -> right.add(value)); return [left, right];"),
    "[[1, 2, 3], [4, 5, 6]]",
  );
  assert.equal(
    executePainlessScript("def spliterator = new HashSet([1, 2]).stream().spliterator(); return [spliterator.hasCharacteristics(Spliterator.DISTINCT), spliterator.hasCharacteristics(Spliterator.ORDERED), spliterator.estimateSize()];"),
    "[true, false, 2]",
  );
  assert.equal(
    executePainlessScript("def spliterator = IntStream.range(1, 4).spliterator(); return [spliterator.hasCharacteristics(Spliterator.SORTED), spliterator.getComparator()];"),
    "[true, null]",
  );
});

test("Painless primitive stream iterators expose typed next methods", () => {
  assert.equal(executePainlessScript("def iterator = IntStream.of(2, 3).iterator(); return [iterator.nextInt(), iterator.nextInt(), iterator.hasNext()];"), "[2, 3, false]");
  assert.equal(executePainlessScript("return LongStream.of(9223372036854775807L).iterator().nextLong();"), "9223372036854775807");
  assert.throws(() => executePainlessScript("return new ArrayList([1]).iterator().nextInt();"), /only available on int stream iterators/u);
});

test("Painless primitive streams return Java-style summary statistics", () => {
  assert.equal(
    executePainlessScript("def stats = IntStream.of(3, 1, 2).summaryStatistics(); return [stats.getCount(), stats.getSum(), stats.getMin(), stats.getAverage(), stats.getMax()];"),
    "[3, 6, 1, 2, 3]",
  );
  assert.equal(
    executePainlessScript("return LongStream.of(9223372036854775807L, 1L).summaryStatistics().getSum();"),
    "-9223372036854775808",
  );
  assert.equal(
    executePainlessScript("def stats = new IntSummaryStatistics(); stats.combine(IntStream.of(4, 5).summaryStatistics()); return [stats.getCount(), stats.getSum()];"),
    "[2, 9]",
  );
});

test("Painless set streams include late additions and detect structural changes during traversal", () => {
  assert.equal(
    executePainlessScript("def values = new HashSet([1, 2]); def stream = values.stream().filter(value -> value > 0); values.add(3); return stream.count();"),
    "3",
  );
  assert.throws(
    () => executePainlessScript("def values = new HashSet([1, 2, 3]); values.stream().forEach(value -> values.add(4)); return values;"),
    /ConcurrentModificationException/u,
  );
});

test("Painless list streams detect structural changes made by terminal callbacks", () => {
  assert.throws(
    () => executePainlessScript("def values = new ArrayList([1, 2]); values.stream().forEach(value -> values.add(3)); return values;"),
    /ConcurrentModificationException/u,
  );
});

test("Painless map-backed set streams observe backing map changes", () => {
  assert.equal(
    executePainlessScript("def backing = new HashMap(); def values = Collections.newSetFromMap(backing); values.add(1); def stream = values.stream().filter(value -> true); backing.put(2, true); return stream.count();"),
    "2",
  );
  assert.throws(
    () => executePainlessScript("def backing = new HashMap(); def values = Collections.newSetFromMap(backing); values.add(1); values.add(2); values.stream().forEach(value -> backing.put(3, true)); return values;"),
    /ConcurrentModificationException/u,
  );
});

test("Painless object optionals expose get while primitive optionals keep typed accessors", () => {
  assert.equal(executePainlessScript("return new ArrayList([7]).stream().findFirst().get();"), "7");
  assert.equal(executePainlessScript("return new ArrayList([7]).stream().findFirst().map(value -> value * 2).filter(value -> value > 10).orElse(-1);"), "14");
  assert.equal(executePainlessScript("return new Random(0L).ints(1).findFirst().getAsInt();"), "-1155484576");
  assert.throws(() => executePainlessScript("return new ArrayList([7]).stream().findFirst().getAsInt();"), /not available for \[object\]/u);
});

test("Painless Optional factories and typed optional terminals follow the 9.6 allowlist", () => {
  assert.equal(
    executePainlessScript("return [Optional.empty().isPresent(), Optional.of('value').get(), Optional.ofNullable(null).orElse('fallback'), OptionalInt.of(4).getAsInt(), OptionalLong.of(5L).getAsLong(), OptionalDouble.of(1.5).orElseGet(() -> 2.5), OptionalInt.empty().orElseGet(() -> 6)];"),
    "[false, value, fallback, 4, 5, 1.5, 6]",
  );
  assert.equal(
    executePainlessScript("def seen = new ArrayList(); OptionalInt.of(2).ifPresent(value -> seen.add(value)); OptionalLong.empty().ifPresent(value -> seen.add(value)); OptionalDouble.of(3.5).ifPresent(value -> seen.add(value)); return seen;"),
    "[2, 3.5]",
  );
  assert.equal(executePainlessScript("return OptionalInt.of(3).orElseThrow(() -> 1);"), "3");
  assert.equal(executePainlessScript("return new IllegalArgumentException('message').getMessage();"), "message");
  assert.throws(() => executePainlessScript("return Optional.of(null);"), /NullPointerException/u);
  assert.throws(() => executePainlessScript("return OptionalInt.empty().getAsInt();"), /NoSuchElementException/u);
  assert.throws(
    () => executePainlessScript("return Optional.empty().orElseThrow(() -> new IllegalArgumentException('missing'));"),
    /IllegalArgumentException: missing/u,
  );
  assert.throws(() => executePainlessScript("return OptionalDouble.of(1.5).getAsLong();"), /not available for \[double\]/u);
});

test("Painless Arrays exposes backed fixed-size lists and deep array helpers", () => {
  assert.equal(
    executePainlessScript("def values = new Object[] {1, 2}; def list = Arrays.asList(values); list.set(0, 3); return [values, list, list.get(1)];"),
    "[[3, 2], [3, 2], 2]",
  );
  assert.throws(() => executePainlessScript("Arrays.asList(1, 2).add(3); return 0;"), /fixed-size list/u);
  assert.equal(
    executePainlessScript("return [Arrays.deepEquals(new Object[] {1, new Object[] {'x', true}}, new Object[] {1, new Object[] {'x', true}}), Arrays.deepHashCode(new Object[] {1, 2}), Arrays.deepToString(new Object[] {new Object[] {1, 2}, new Object[] {'x', true}})];"),
    "[true, 994, [[1, 2], [x, true]]]",
  );
});

test("Painless Base64 supports basic, URL, and MIME encoders and decoders", () => {
  assert.equal(
    executePainlessScript("return [Base64.getEncoder().encodeToString(new byte[] {1, 2, 3, 4, 5}), Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {-1, -2, -3}), Base64.getDecoder().decode('AQIDBAU=')];"),
    "[AQIDBAU=, __79, [1, 2, 3, 4, 5]]",
  );
  assert.equal(
    executePainlessScript("def encoded = new byte[] {0, 0, 0, 0}; def encodedLength = Base64.getEncoder().encode(new byte[] {1, 2, 3}, encoded); def decoded = new byte[] {0, 0, 0}; def decodedLength = Base64.getDecoder().decode(encoded, decoded); return [encodedLength, encoded, decodedLength, decoded];"),
    "[4, [65, 81, 73, 68], 3, [1, 2, 3]]",
  );
  assert.equal(
    executePainlessScript("def mime = Base64.getMimeEncoder(4, new byte[] {13, 10}).encodeToString(new byte[] {1, 2, 3, 4, 5, 6}); return [mime, Base64.getMimeDecoder().decode(mime)];"),
    "[AQID\r\nBAUG, [1, 2, 3, 4, 5, 6]]",
  );
  assert.throws(() => executePainlessScript("return Base64.getDecoder().decode('AQ$D');"), /Illegal Base64 character/u);
  assert.throws(() => executePainlessScript("Base64.getMimeEncoder(4, new byte[] {65}); return 0;"), /must not contain Base64 characters/u);
});

test("Painless ArrayDeque implements queue and double-ended collection behavior", () => {
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque(); deque.addFirst(2); deque.offerLast(3); deque.push(1); return [deque.toArray(), deque.getFirst(), deque.getLast(), deque.size(), deque.contains(2), deque.offerFirst(0), deque.add(4)];"),
    "[[1, 2, 3], 1, 3, 3, true, true, true]",
  );
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque([1, 2, 3]); def found = deque.removeFirstOccurrence(2); def tail = deque.pollLast(); def head = deque.remove(); return [found, tail, head, deque.isEmpty(), deque.poll(), deque.peek()];"),
    "[true, 3, 1, true, null, null]",
  );
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque([1, 2]); def added = deque.addAll([2, 3]); def contained = deque.containsAll([1, 3]); def removed = deque.removeAll([2]); def retained = deque.retainAll([1]); def destination = new Object[] {9, 9, 9}; def returned = deque.toArray(destination); return [added, contained, removed, retained, deque.toArray(), returned, destination];"),
    "[true, true, true, true, [1], [1, null, 9], [1, null, 9]]",
  );
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque([1, 2]); return [deque.pop(), deque.pop()];"),
    "[1, 2]",
  );
  assert.throws(() => executePainlessScript("new ArrayDeque().pop(); return 0;"), /NoSuchElementException/u);
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque([1, 2, 3, 4]); def visited = new ArrayList(); deque.forEach(value -> visited.add(value)); def changed = deque.removeIf(value -> value % 2 == 0); return [visited, deque.toArray(), changed];"),
    "[[1, 2, 3, 4], [1, 3], true]",
  );
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque([1, 2, 3]); def iterator = deque.descendingIterator(); def first = iterator.next(); iterator.remove(); return [first, deque.toArray(), iterator.next()];"),
    "[3, [1, 2], 2]",
  );
  assert.equal(
    executePainlessScript("def deque = new ArrayDeque([1, 2]); def copy = deque.clone(); copy.addLast(3); def stream = deque.stream(); return [deque.toArray(), copy.toArray(), stream.toArray(), deque.spliterator().hasCharacteristics(Spliterator.NONNULL)];"),
    "[[1, 2], [1, 2, 3], [1, 2], true]",
  );
  assert.throws(
    () => executePainlessScript("def deque = new ArrayDeque([1, 2]); def iterator = deque.iterator(); deque.addLast(3); iterator.next(); return 0;"),
    /ConcurrentModificationException/u,
  );
  assert.throws(() => executePainlessScript("new ArrayDeque().addLast(null); return 0;"), /NullPointerException/u);
  assert.throws(() => executePainlessScript("new ArrayDeque(Arrays.asList(1, null)); return 0;"), /NullPointerException/u);
});

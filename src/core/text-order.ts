/**
 * Orders strings like Elasticsearch: by the bytes of their UTF-8 form, not by the rules of a language.
 * Only characters beyond U+FFFF need care, because UTF-16 stores them as units that sort before U+E000.
 */
export function compareText(left: string, right: string): number {
  if (left === right) return 0;
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index += 1) {
    const first = left.charCodeAt(index);
    const second = right.charCodeAt(index);
    if (first === second) continue;
    const firstIsSurrogate = first >= 0xd800 && first < 0xe000;
    const secondIsSurrogate = second >= 0xd800 && second < 0xe000;
    if (firstIsSurrogate !== secondIsSurrogate) return firstIsSurrogate ? 1 : -1;
    return first - second;
  }
  return left.length - right.length;
}

/*
 * Copyright 2026 Nowledge
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { describe, expect, test } from "bun:test";
import { parseLosslessJson, stringifyParameters } from "../src/json.ts";

describe("lossless boundary JSON", () => {
  test("keeps safe integers as numbers and wide integers as bigint", () => {
    expect(parseLosslessJson("[9007199254740991,9007199254740992,-9223372036854775808,1.5]")).toEqual([
      9007199254740991,
      9007199254740992n,
      -9223372036854775808n,
      1.5,
    ]);
  });

  test("preserves nested records and event text on both numeric paths", () => {
    const body = JSON.stringify({ message: '日志 "ready"\nC:\\tmp\\', id: "9223372036854775807" });
    for (const seq of ["123", "9223372036854775807"]) {
      const text = `{"rows":[[${seq},${JSON.stringify(body)},{"__proto__":{"ok":true}}]]}`;
      const result = parseLosslessJson(text) as { rows: [[number | bigint, string, Record<string, unknown>]] };
      const [id, message, metadata] = result.rows[0];
      expect(id).toBe(seq === "123" ? 123 : 9223372036854775807n);
      expect(message).toBe(body);
      expect(Object.getPrototypeOf(result)).toBeNull();
      expect(Object.getPrototypeOf(metadata)).toBeNull();
      expect(Object.getPrototypeOf(metadata["__proto__"] as object)).toBeNull();
      expect(metadata["__proto__"]).toEqual({ ok: true });
    }
  });

  test("recognizes wide integer token boundaries without changing floats or signed zero", () => {
    expect(parseLosslessJson("9007199254740993")).toBe(9007199254740993n);
    expect(parseLosslessJson('{"id":-9007199254740993}')).toEqual({ id: -9007199254740993n });
    expect(parseLosslessJson("[0,9007199254740993,\n -9007199254740993]")).toEqual([
      0, 9007199254740993n, -9007199254740993n,
    ]);
    expect(parseLosslessJson("[-0,-0.0,-0e2,9007199254740993.0,1e20]")).toEqual([
      0, -0, -0, 9007199254740992, 1e20,
    ]);
    expect(parseLosslessJson("[-0.0,-0e2,1e20]")).toEqual([-0, -0, 1e20]);
  });

  test("rejects invalid strings with and without wide integers", () => {
    for (const seq of ["1", "9007199254740993"]) {
      for (const invalid of ['"raw\nline"', '"bad\\q"', '"unfinished\\']) {
        expect(() => parseLosslessJson(`[${seq},${invalid}]`)).toThrow(SyntaxError);
      }
    }
  });

  test("does not let an object key mutate the parser result prototype", () => {
    const parsed = parseLosslessJson('{"__proto__":{"polluted":true},"constructor":1}') as Record<
      string,
      unknown
    >;
    expect(Object.getPrototypeOf(parsed)).toBeNull();
    expect(parsed["__proto__"]).toEqual({ polluted: true });
    expect(parsed["constructor"]).toBe(1);
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();
  });

  test("serializes bigint and binary values without precision loss", () => {
    expect(
      stringifyParameters({
        maximum: 9223372036854775807n,
        binary: new Uint8Array([0, 255]),
      }),
    ).toBe('{"maximum":9223372036854775807,"binary":{"$binary":"AP8="}}');
  });

  test("rejects invalid parameter graphs", () => {
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    expect(() => stringifyParameters(cyclic)).toThrow("must not contain cycles");
    expect(() => stringifyParameters(Number.NaN)).toThrow("finite numbers");
    expect(() => stringifyParameters(9007199254740992)).toThrow("must use bigint");
  });

  test("rejects sparse arrays at the SQL and nested-list boundaries", () => {
    for (const array of [new Array(1), new Array(3), [, 1], [1, , 2]]) {
      expect(() => stringifyParameters(array)).toThrow("must not contain holes");
      expect(() => stringifyParameters({ values: array })).toThrow("must not contain holes");
    }
    expect(() => stringifyParameters([undefined])).toThrow("unsupported HawDB parameter type");
    expect(stringifyParameters([null, [], [1, null]])).toBe("[null,[],[1,null]]");
  });
});

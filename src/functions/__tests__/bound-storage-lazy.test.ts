// Copyright 2025, 2026 Query Farm LLC - https://query.farm
// BoundStorage must not touch its backend until a storage method is called.
//
// Every table function builds a BoundStorage over the lazy default-storage
// proxy, and most never use it. Resolving the backend in the constructor
// picked SQLite, which throws on workerd ("FunctionStorageSqlite requires
// Node.js or Bun"), so every Cloudflare worker without storage configured
// failed its first query from 0.51.0 on.

import { describe, expect, test } from "bun:test";
import { BoundStorage, type FunctionStorage } from "../storage.js";

const enc = (s: string) => new TextEncoder().encode(s);
const dec = (b: Uint8Array) => new TextDecoder().decode(b);

describe("BoundStorage backend resolution", () => {
  test("constructing does not touch the backend", () => {
    const untouchable = new Proxy({} as FunctionStorage, {
      get() {
        throw new Error("backend touched");
      },
    });
    expect(() => new BoundStorage(untouchable, new Uint8Array(16), null, "att-x")).not.toThrow();
  });

  test("the first call routes through forShard with the shard key, once", async () => {
    const shards: string[] = [];
    const calls: string[] = [];
    const shard = {
      stateGet: async (_e: Uint8Array, ns: Uint8Array, key: Uint8Array) => {
        calls.push(`${dec(ns)}/${dec(key)}`);
        return null;
      },
    } as unknown as FunctionStorage;
    const base = {
      forShard: (key: string) => {
        shards.push(key);
        return shard;
      },
    } as unknown as FunctionStorage;
    const bound = new BoundStorage(base, new Uint8Array(16), null, "att-x");
    expect(shards).toEqual([]);
    await bound.stateGet(enc("ns"), enc("a"));
    await bound.stateGet(enc("ns"), enc("b"));
    expect(shards).toEqual(["att-x"]);
    expect(calls).toEqual(["ns/a", "ns/b"]);
  });
});

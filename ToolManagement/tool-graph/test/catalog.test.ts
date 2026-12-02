import test from "node:test"
import assert from "node:assert/strict"
import { mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join, resolve } from "node:path"
import { api, Gateway } from "../src/api.ts"
import { localBackend } from "../src/backends.ts"
import { Catalog } from "../src/catalog.ts"
import { generate } from "../src/generate.ts"
import { type Tool } from "../src/types.ts"
import { listen, close, request } from "./helpers.ts"

const example = resolve(import.meta.dirname, "../examples/weather.ts")
const manifest = resolve(import.meta.dirname, "../examples/weather.tools.json")
const sample: Tool = { name: "same", description: "test", inputSchema: { type: "object" } }

test("signatures produce the checked-in contracts and graph traversal finds consumers", async t => {
  assert.deepEqual(generate(example), JSON.parse(readFileSync(manifest, "utf8")))
  const graph = new Catalog(":memory:")
  t.after(() => graph.close())
  const gateway = new Gateway(graph, [localBackend("weather", example, manifest)])
  await gateway.start()
  const server = api(gateway, "test-client")
  const url = await listen(server)
  t.after(() => close(server))
  assert.equal((await fetch(url + "/tools")).status, 401)
  assert.equal((await request(url, "/tools?limit=-2")).status, 400)
  const first = await (await request(url, "/tools?limit=1")).json()
  const next = await (await request(url, "/tools?limit=1&after=" + first.next)).json()
  assert.equal(next.tools[0].id, "weather:to_fahrenheit")
  assert.equal(next.next, null)
  const descriptor = await (await request(url, "/tools/weather%3Ato_celsius")).json()
  const consumers = await (await request(url, "/schemas/" + descriptor.outputSchemaId + "/accepts")).json()
  assert.deepEqual(consumers.tools.map((x: {id: string}) => x.id), ["weather:to_fahrenheit"])
  const valid = await request(url, "/tools/weather:to_celsius/call", { arguments: { fahrenheit: 32 } })
  assert.deepEqual(await valid.json(), { result: { celsius: 0 } })
  assert.equal((await request(url, "/tools/weather:to_celsius/call", { arguments: { fahrenheit: "32" } })).status, 422)
})

test("duplicate names, invalid refresh, stale edges, restart, and backend removal", () => {
  const dir = mkdtempSync(join(tmpdir(), "tool-graph-"))
  const file = join(dir, "graph.sqlite")
  let graph = new Catalog(file)
  try {
    graph.replace("one", [sample])
    graph.replace("two", [sample])
    assert.throws(() => graph.replace("one", [sample, sample]))
    assert.throws(() => graph.replace("one", [{ ...sample, inputSchema: { type: "invalid" } }]))
    assert.equal(graph.list().length, 2)
    const input = graph.route("one:same").input
    assert.equal(graph.neighbors(input, "accepts").length, 2)
    graph.close()
    graph = new Catalog(file)
    assert.equal(graph.dispatch("two:same").input({}), true)
    graph.replace("one", [])
    assert.deepEqual(graph.neighbors(input, "accepts").map(r => r.id), ["two:same"])
    graph.retain(new Set())
    assert.deepEqual(graph.list(), [])
    assert.throws(() => graph.dispatch("two:same"))
  } finally {
    graph.close()
    rmSync(dir, { recursive: true, force: true })
  }
})

test("a concurrent refresh shares one discovery and preserves the contract of an in-flight call", async t => {
  const dir = mkdtempSync(join(tmpdir(), "graph-publish-"))
  const graph = new Catalog(join(dir, "graph.sqlite"))
  t.after(() => { graph.close(); rmSync(dir, { recursive: true, force: true }) })
  let listCount = 0
  let output = { type: "string" }
  let finish!: (result: unknown) => void
  const gateway = new Gateway(graph, [{
    id: "worker",
    async list() { listCount++; return [{ ...sample, outputSchema: output }] },
    async call() { return new Promise(resolve => { finish = resolve }) }
  }])
  await gateway.start()
  const call = gateway.call("worker:same", {})
  output = { type: "number" }
  await Promise.all([gateway.refresh("worker"), gateway.refresh("worker")])
  assert.equal(listCount, 2)
  finish("original")
  assert.equal(await call, "original")
  const wrong = gateway.call("worker:same", {})
  finish("wrong")
  await assert.rejects(wrong, /output schema/)
})

test("optional fields, named types, enums, arrays, and nullable async results survive generation", async t => {
  const graph = new Catalog(":memory:")
  t.after(() => graph.close())
  const tools = generate(resolve(import.meta.dirname, "fixtures/runs.ts"))
  graph.replace("runs", tools)
  const { input, output } = graph.dispatch("runs:get_run")
  assert.equal(input({ id: "a" }), true)
  assert.equal(input({ verbose: false }), false)
  assert.equal(output!(null), true)
  assert.equal(output!({ id: "a", state: "running", counts: [1, 2] }), true)
  assert.equal(output!({ id: "a", state: "unknown", counts: [] }), false)
  assert.equal(output!({ id: "a", state: "finished", counts: ["2"] }), false)
})

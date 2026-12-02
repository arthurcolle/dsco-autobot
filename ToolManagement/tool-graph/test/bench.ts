import { performance } from "node:perf_hooks"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { api, Gateway } from "../src/api.ts"
import { nativeBackend } from "../src/backends.ts"
import { Catalog } from "../src/catalog.ts"
import type { Tool } from "../src/types.ts"
import { close, listen, request } from "./helpers.ts"
import { pythonWorker } from "./python-worker.ts"

const count = 50000
const classes = 256
const requests = 4000
const concurrency = 16
const dir = mkdtempSync(join(tmpdir(), "bench-tool-graph-"))
const graph = new Catalog(join(dir, "graph.sqlite"))
const schemas = Array.from({ length: classes }, (_, i) => ({
  type: "object", required: ["n"], properties: { n: { type: "integer", minimum: i } }, additionalProperties: false
}))
const tools: Tool[] = Array.from({ length: count }, (_, i) => ({
  name: "tool_" + i, description: "Benchmark tool " + i,
  inputSchema: schemas[i % classes], outputSchema: schemas[(i + 1) % classes]
}))
const records: object[] = []
function record(label: string, elapsed: number, times: number[], clients: number) {
  times.sort((a, b) => a - b)
  const percentile = (p: number) => Number(times[Math.ceil(p * times.length) - 1].toFixed(4))
  records.push({ label, requests: times.length, clients, perSecond: Math.round(times.length * 1000 / elapsed),
    p50_ms: percentile(.50), p95_ms: percentile(.95), p99_ms: percentile(.99) })
}
function sync(label: string, work: (i: number) => void) {
  for (let i = 0; i < 500; i++) work(i)
  const times: number[] = []
  const start = performance.now()
  for (let i = 0; i < count; i++) {
    const before = performance.now()
    work(i)
    times.push(performance.now() - before)
  }
  record(label, performance.now() - start, times, 1)
}
async function http(label: string, work: (i: number) => Promise<Response>) {
  async function consume(i: number) {
    const response = await work(i)
    if (!response.ok) throw Error(label + " HTTP " + response.status)
    const data = await response.json()
    if (label.includes("ledger_summary")) {
      const result = data.result
      if (result.isError || JSON.parse(result.content[0].text).work_items !== 0) throw Error("Invalid ledger result")
    }
  }
  for (let i = 0; i < 50; i++) await consume(i)
  const times: number[] = []
  let next = 0
  const start = performance.now()
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (next < requests) {
      const i = next++
      const before = performance.now()
      await consume(i)
      times.push(performance.now() - before)
    }
  }))
  record(label, performance.now() - start, times, concurrency)
}
const worker = process.argv.includes("--native") ? await pythonWorker("native.unit_fabric.server:app", "off") : null
const sources = [{ id: "bench", async list() { return tools }, async call() { return { n: classes } } }]
const native = worker ? nativeBackend("units", worker.url + "/mcp", ["ledger_summary"], "test-worker") : null
const gateway = new Gateway(graph, native ? [...sources, native] : sources)
const server = api(gateway, "test-client")
try {
  const start = performance.now()
  await gateway.start()
  const import_ms = Math.round(performance.now() - start)
  const url = await listen(server)
  const id = (i: number) => "bench:tool_" + ((i * 7919) % count)
  const hash = graph.route(id(0)).input
  sync("prepared route lookup", i => { graph.route(id(i)) })
  sync("reverse edge page (25)", () => { graph.neighbors(hash, "accepts", "", 25) })
  await http("HTTP descriptor", i => request(url, "/tools/" + id(i)))
  await http("HTTP validated local call", i => request(url, "/tools/" + id(i) + "/call", { arguments: { n: classes } }))
  await Promise.all([
    gateway.refresh("bench"),
    http("HTTP descriptor during one catalog refresh", i => request(url, "/tools/" + id(i)))
  ])
  if (worker) {
    await http("direct Python ledger_summary", i => fetch(worker.url + "/mcp", {
      method: "POST", headers: { authorization: "Bearer test-worker", "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: i, method: "tools/call", params: { name: "ledger_summary", arguments: {} } })
    }))
    await http("gateway to Python ledger_summary", () => request(url, "/tools/units:ledger_summary/call", { arguments: {} }))
  }
  console.log(JSON.stringify({ node: process.version, synthetic_tools: count, distinct_synthetic_schemas: classes,
    import_ms, records }, null, 2))
} finally {
  if (server.listening) await close(server)
  if (worker) await worker.stop()
  graph.close()
  rmSync(dir, { recursive: true, force: true })
}

import test from "node:test"
import assert from "node:assert/strict"
import { createServer } from "node:http"
import { readFileSync } from "node:fs"
import { api, Gateway } from "../src/api.ts"
import { Catalog } from "../src/catalog.ts"
import { integrationBackend } from "../src/backends.ts"
import { to_celsius } from "../examples/weather.ts"
import { close, listen, request } from "./helpers.ts"
import { pythonWorker } from "./python-worker.ts"

test("Python IntegrationServer routes discovery and execution through its stock MCPAdapter", async t => {
  const manifest = JSON.parse(readFileSync(new URL("../examples/weather.tools.json", import.meta.url), "utf8"))
  const worker = createServer(async (req, res) => {
    res.setHeader("content-type", "application/json")
    if (req.url === "/tools") return res.end(JSON.stringify({ tools: manifest }))
    if (req.url === "/tools/to_celsius/execute") {
      let body = ""
      for await (const chunk of req) body += chunk
      return res.end(JSON.stringify(to_celsius(JSON.parse(body).arguments)))
    }
    res.writeHead(503).end()
  })
  const weatherUrl = await listen(worker)
  t.after(() => close(worker))
  const legacy = await pythonWorker("legacy_fixture:app", "on", { WEATHER_URL: weatherUrl })
  t.after(legacy.stop)
  const graph = new Catalog(":memory:")
  t.after(() => graph.close())
  const gateway = new Gateway(graph, [integrationBackend("legacy", legacy.url, ["to_celsius", "to_fahrenheit"])])
  await gateway.start()
  const server = api(gateway, "test-client")
  const url = await listen(server)
  t.after(() => close(server))
  const list = await (await request(url, "/tools?backend=legacy")).json()
  assert.equal(list.tools.length, 2)
  const call = await request(url, "/tools/legacy:to_celsius/call", { arguments: { fahrenheit: 212 } })
  assert.deepEqual(await call.json(), { result: { celsius: 100 } })
  // The legacy gateway wraps an upstream 503 as a 200 with status=error.
  assert.equal((await request(url, "/tools/legacy:to_fahrenheit/call", { arguments: { celsius: 100 } })).status, 502)
})

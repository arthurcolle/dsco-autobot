import test from "node:test"
import assert from "node:assert/strict"
import { api, Gateway } from "../src/api.ts"
import { nativeBackend } from "../src/backends.ts"
import { Catalog } from "../src/catalog.ts"
import { close, listen, request } from "./helpers.ts"

import { pythonWorker } from "./python-worker.ts"

test("actual Python Unit Fabric over authenticated HTTP and native MCP", { timeout: 30000 }, async t => {
  const worker = await pythonWorker("native.unit_fabric.server:app", "off")
  t.after(worker.stop)
  const endpoint = worker.url + "/mcp"
  const allow = ["unit_register", "unit_list", "ledger_summary"]
  await assert.rejects(nativeBackend("units", endpoint, allow).list(), /401/)
  const graph = new Catalog(":memory:")
  t.after(() => graph.close())
  const gateway = new Gateway(graph, [nativeBackend("units", endpoint, allow, "test-worker")])
  await gateway.start()
  const server = api(gateway, "test-client")
  const url = await listen(server)
  t.after(() => close(server))
  const list = await (await request(url, "/tools?backend=units")).json()
  assert.equal(list.tools.length, 3)
  async function call(name: string, args: unknown) {
    return request(url, "/tools/units:" + name + "/call", { arguments: args })
  }
  assert.equal((await call("unit_register", { id: "bench", kind: "invalid" })).status, 422)
  assert.equal((await call("unit_execute", {})).status, 404)
  assert.equal((await call("unit_register", { id: "bench", kind: "team", members: [] })).status, 200)
  const listed = await (await call("unit_list", {})).json()
  assert.equal(JSON.parse(listed.result.content[0].text).units[0].id, "bench")
  const ledger = await (await call("ledger_summary", {})).json()
  assert.equal(JSON.parse(ledger.result.content[0].text).work_items, 0)
})

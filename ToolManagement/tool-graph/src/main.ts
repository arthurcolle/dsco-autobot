import { readFile } from "node:fs/promises"
import { dirname, resolve } from "node:path"
import { api, Gateway } from "./api.ts"
import { integrationBackend, localBackend, nativeBackend } from "./backends.ts"
import { Catalog } from "./catalog.ts"
import { object, validName } from "./types.ts"

const filename = resolve(process.argv[2] ?? "backends.json")
const config: unknown = JSON.parse(await readFile(filename, "utf8"))
if (!Array.isArray(config)) throw Error("Expected an array of backends")
const sources = config.map(row => {
  if (!object(row) || !validName(row.id)) throw Error("Invalid backend")
  if (row.kind === "local" && typeof row.module === "string" && typeof row.manifest === "string") {
    return localBackend(row.id, resolve(dirname(filename), row.module), resolve(dirname(filename), row.manifest))
  }
  if ((row.kind === "native" || row.kind === "integration") && typeof row.url === "string" && Array.isArray(row.allow)) {
    let bearer: string | undefined
    if (row.bearerEnv !== undefined) {
      if (typeof row.bearerEnv !== "string" || !(bearer = process.env[row.bearerEnv])) throw Error("Missing worker credential for " + row.id)
    }
    const remote = row.kind === "native" ? nativeBackend : integrationBackend
    return remote(row.id, row.url, row.allow, bearer)
  }
  throw Error("Invalid configuration for " + row.id)
})
const graph = new Catalog(process.env.TOOL_GRAPH_DB ?? "tool-graph.sqlite")
const gateway = new Gateway(graph, sources)
const server = api(gateway, process.env.TOOL_GRAPH_TOKEN ?? "")
await gateway.start()
server.listen(Number(process.env.PORT ?? 8210), "127.0.0.1", () => {
  console.log("Listening on", server.address())
})
function shutdown() {
  server.close(() => graph.close())
}
process.once("SIGINT", shutdown)
process.once("SIGTERM", shutdown)

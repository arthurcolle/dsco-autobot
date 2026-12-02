import { createHash, timingSafeEqual } from "node:crypto"
import { createServer, type IncomingMessage } from "node:http"
import { Catalog } from "./catalog.ts"
import { ApiError, object, validName, type Backend } from "./types.ts"

export class Gateway {
  readonly graph: Catalog
  private readonly backends: Map<string, Backend>
  private readonly pending = new Map<string, Promise<number>>()

  constructor(graph: Catalog, sources: Backend[]) {
    this.graph = graph
    this.backends = new Map(sources.map(source => [source.id, source]))
    if (this.backends.size !== sources.length || !sources.every(s => validName(s.id))) {
      throw Error("Backend IDs must be valid and unique")
    }
  }

  async start() {
    // No requests are admitted until every configured manifest has been checked.
    await Promise.all(Array.from(this.backends.keys(), id => this.refresh(id)))
    this.graph.retain(new Set(this.backends.keys()))
  }

  refresh(id: string): Promise<number> {
    const source = this.backends.get(id)
    if (!source) throw new ApiError(404, "Unknown backend")
    const pending = this.pending.get(id)
    if (pending) return pending
    const task = source.list().then(async tools => {
      await this.graph.publish(id, tools)
      return tools.length
    }).finally(() => this.pending.delete(id))
    this.pending.set(id, task)
    return task
  }

  async call(id: string, args: unknown) {
    const { route, input, output } = this.graph.dispatch(id)
    const source = this.backends.get(route.backend)
    if (!source) throw new ApiError(404, "Unknown backend")
    if (!object(args)) throw new ApiError(422, "Expected an argument object")
    if (!input(args)) {
      const issue = input.errors?.[0]
      throw new ApiError(422, "Invalid arguments" + (issue ? " " + issue.instancePath + " " + issue.message : ""))
    }
    const result = await source.call(route.name, args, !!output)
    if (output && !output(result)) throw new ApiError(502, "Result violates declared output schema")
    return result
  }
}

async function body(req: IncomingMessage): Promise<unknown> {
  if (req.headers["content-type"]?.split(";")[0].trim() !== "application/json") throw new ApiError(415, "Expected application/json")
  const parts: Buffer[] = []
  let length = 0
  for await (const part of req.iterator({ destroyOnReturn: false })) {
    const chunk = Buffer.from(part)
    length += chunk.length
    if (length > 1024 * 1024) {
      req.resume()
      throw new ApiError(413, "Request too large")
    }
    parts.push(chunk)
  }
  try { return JSON.parse(Buffer.concat(parts).toString("utf8")) }
  catch { throw new ApiError(400, "Invalid JSON") }
}

export function api(gateway: Gateway, bearer: string) {
  if (!bearer) throw Error("A gateway bearer token is required")
  const digest = (s: string) => createHash("sha256").update(s).digest()
  const expected = digest("Bearer " + bearer)
  return createServer({ requestTimeout: 15000, headersTimeout: 10000 }, async (req, res) => {
    function send(status: number, data: unknown) {
      const bytes = JSON.stringify(data)
      res.writeHead(status, { "content-type": "application/json", "cache-control": "no-store" })
      res.end(bytes)
    }
    try {
      const url = new URL(req.url ?? "/", "http://localhost")
      if (req.method === "GET" && url.pathname === "/health") return send(200, { status: "ok" })
      if (!timingSafeEqual(expected, digest(req.headers.authorization ?? ""))) {
        res.setHeader("www-authenticate", "Bearer")
        throw new ApiError(401, "Invalid gateway credential")
      }
      let parts: string[]
      try { parts = url.pathname.slice(1).split("/").map(decodeURIComponent) }
      catch { throw new ApiError(400, "Invalid path encoding") }
      const [root, id, action, extra] = parts
      if (extra !== undefined) throw new ApiError(404, "Unknown route")
      if (root === "tools" && id && !action && req.method === "GET") return send(200, gateway.graph.describe(id))
      if (root === "tools" && id && action === "call" && req.method === "POST") {
        const payload = await body(req)
        if (!object(payload) || !Object.hasOwn(payload, "arguments")) throw new ApiError(400, "Expected arguments")
        return send(200, { result: await gateway.call(id, payload.arguments) })
      }
      if (root === "backends" && id && action === "refresh" && req.method === "POST") {
        return send(200, { tools: await gateway.refresh(id) })
      }
      if (req.method === "GET" && ((root === "tools" && !id) ||
          (root === "schemas" && id && (action === "accepts" || action === "produces")))) {
        const size = Number(url.searchParams.get("limit") ?? "50")
        if (!Number.isInteger(size) || size < 1 || size > 250) throw new ApiError(400, "limit must be 1..250")
        const after = url.searchParams.get("after") ?? ""
        const rows = action === "accepts" || action === "produces"
          ? gateway.graph.neighbors(id, action, after, size + 1)
          : gateway.graph.list(after, size + 1, url.searchParams.get("backend") ?? undefined)
        const page = rows.slice(0, size)
        return send(200, { tools: page, next: rows.length > size ? page[size - 1].id : null })
      }
      throw new ApiError(404, "Unknown route")
    } catch (error) {
      const known = error instanceof ApiError
      if (!known) console.error("Tool graph request failed", error instanceof Error ? error.name : "UnknownError")
      send(known ? error.status : 500, { error: known ? error.message : "Internal gateway error" })
    }
  })
}

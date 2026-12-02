import { readFile } from "node:fs/promises"
import { pathToFileURL } from "node:url"
import { ApiError, object, validName, type Backend, type Tool } from "./types.ts"

export function localBackend(id: string, module: string, manifest: string): Backend {
  let handlers: Record<string, unknown>
  return {
    id,
    async list() {
      handlers = await import(pathToFileURL(module).href)
      const tools: Tool[] = JSON.parse(await readFile(manifest, "utf8"))
      for (const tool of tools) {
        if (!Object.hasOwn(handlers, tool.name) || typeof handlers[tool.name] !== "function") {
          throw Error("Missing local handler " + tool.name)
        }
      }
      return tools
    },
    async call(name, args) {
      const handler = handlers[name]
      if (typeof handler !== "function") throw new ApiError(502, "Missing registered handler")
      return await handler(args)
    }
  }
}

// Only operator configuration supplies destinations and credentials.
function transport(endpoint: string, bearer?: string) {
  const url = new URL(endpoint)
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
    throw Error("Invalid worker URL")
  }
  const base = url.href.replace(/\/$/, "")
  return async (path: string, body?: unknown) => {
    try {
      const response = await fetch(base + path, {
        method: body === undefined ? "GET" : "POST", redirect: "error", signal: AbortSignal.timeout(10000),
        headers: { "Content-Type": "application/json", ...(bearer ? { Authorization: "Bearer " + bearer } : {}) },
        body: body === undefined ? undefined : JSON.stringify(body)
      })
      if (!response.ok) {
        await response.body?.cancel()
        throw new ApiError(502, "Worker HTTP " + response.status)
      }
      const chunks: Uint8Array[] = []
      let bytes = 0
      for await (const chunk of response.body!) {
        bytes += chunk.length
        if (bytes > 8 * 1024 * 1024) throw new ApiError(502, "Worker response too large")
        chunks.push(chunk)
      }
      const reply: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"))
      if (!object(reply)) throw new ApiError(502, "Invalid worker response")
      return reply
    } catch (error) {
      if (error instanceof ApiError) throw error
      if (error instanceof Error && error.name === "TimeoutError") throw new ApiError(504, "Worker timeout")
      throw new ApiError(502, "Worker unavailable or invalid response")
    }
  }
}

function selection(allowed: string[]) {
  if (!Array.isArray(allowed) || !allowed.every(validName)) throw Error("Expected an allowlist of tool names")
  const names = new Set(allowed)
  return {
    catalog(reply: Record<string, unknown>): Tool[] {
      if (!Array.isArray(reply.tools) || reply.nextCursor) throw new ApiError(502, "Expected a complete tool catalog")
      return reply.tools.filter(tool => object(tool) && names.has(String(tool.name)))
        .map(tool => ({ ...tool, description: tool.description ?? "" }))
    },
    check(name: string) {
      if (!names.has(name)) throw new ApiError(404, "Unknown tool")
    }
  }
}

// NativeMCPBase uses stateless JSON-RPC over HTTP.
export function nativeBackend(id: string, endpoint: string, allowed: string[], bearer?: string): Backend {
  const send = transport(endpoint, bearer)
  const select = selection(allowed)
  let sequence = 0
  async function rpc(method: string, params: Record<string, unknown>) {
    const requestId = ++sequence
    const reply = await send("", { jsonrpc: "2.0", id: requestId, method, params })
    if (reply.jsonrpc !== "2.0" || reply.id !== requestId || reply.error !== undefined || !object(reply.result)) {
      throw new ApiError(502, "Invalid or failed worker RPC")
    }
    return reply.result
  }
  return {
    id,
    async list() { return select.catalog(await rpc("tools/list", {})) },
    async call(name, args, expectsOutput) {
      select.check(name)
      const result = await rpc("tools/call", { name, arguments: args })
      if (result.isError === true) throw new ApiError(502, "Worker reported a tool error")
      if (expectsOutput) {
        if (!Object.hasOwn(result, "structuredContent")) throw new ApiError(502, "Worker omitted structured output")
        return result.structuredContent
      }
      return result
    }
  }
}

// IntegrationServer returns HTTP 200 for both successful and failed executions.
export function integrationBackend(id: string, endpoint: string, allowed: string[], bearer?: string): Backend {
  const send = transport(endpoint, bearer)
  const select = selection(allowed)
  return {
    id,
    async list() { return select.catalog(await send("/tools/mcp")) },
    async call(name, inputs) {
      select.check(name)
      const reply = await send("/execute", { tool_name: name, inputs })
      if (reply.status !== "success" || reply.tool_name !== name || !Object.hasOwn(reply, "result")) {
        throw new ApiError(502, "Integration Server reported a tool error")
      }
      return reply.result
    }
  }
}

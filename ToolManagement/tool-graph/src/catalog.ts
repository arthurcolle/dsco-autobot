import { Worker } from "node:worker_threads"
import { DatabaseSync } from "node:sqlite"
import type { ValidateFunction } from "ajv"
import { compile, fingerprint } from "./schema.ts"
import { ApiError, object, validName, type Schema, type Tool } from "./types.ts"

interface Route {
  id: string
  backend: string
  name: string
  input: string
  output: string | null
}
export type Direction = "accepts" | "produces"

export class Catalog {
  private readonly path: string
  private readonly db: DatabaseSync
  private readonly validators = new Map<string, ValidateFunction>()
  private readonly statements

  constructor(path: string) {
    this.path = path
    this.db = new DatabaseSync(path)
    this.db.exec(`
      PRAGMA foreign_keys=ON;
      PRAGMA journal_mode=WAL;
      PRAGMA busy_timeout=3000;
      CREATE TABLE IF NOT EXISTS backend (id TEXT PRIMARY KEY) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS schema_node (id TEXT PRIMARY KEY, body TEXT NOT NULL) WITHOUT ROWID;
      -- Each tool has exactly one owner and input edge, and at most one output edge.
      CREATE TABLE IF NOT EXISTS tool (
        id TEXT PRIMARY KEY, backend TEXT NOT NULL REFERENCES backend ON DELETE CASCADE,
        name TEXT NOT NULL, description TEXT NOT NULL,
        input TEXT NOT NULL REFERENCES schema_node, output TEXT REFERENCES schema_node
      ) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS owned ON tool(backend,id);
      CREATE INDEX IF NOT EXISTS accepts ON tool(input,id);
      CREATE INDEX IF NOT EXISTS produces ON tool(output,id);
    `)
    const db = this.db
    this.statements = {
      addBackend: db.prepare("INSERT OR IGNORE INTO backend VALUES (?)"),
      clear: db.prepare("DELETE FROM tool WHERE backend=?"),
      addSchema: db.prepare("INSERT OR IGNORE INTO schema_node VALUES (?,?)"),
      addTool: db.prepare("INSERT INTO tool VALUES (?,?,?,?,?,?)"),
      route: db.prepare("SELECT id,backend,name,input,output FROM tool WHERE id=?"),
      describe: db.prepare(`SELECT t.*, i.body AS inputBody, o.body AS outputBody FROM tool t
        JOIN schema_node i ON i.id=t.input LEFT JOIN schema_node o ON o.id=t.output WHERE t.id=?`),
      all: db.prepare("SELECT id,description FROM tool WHERE id>? ORDER BY id LIMIT ?"),
      owned: db.prepare("SELECT id,description FROM tool WHERE backend=? AND id>? ORDER BY id LIMIT ?"),
      accepts: db.prepare("SELECT id,description FROM tool WHERE input=? AND id>? ORDER BY id LIMIT ?"),
      produces: db.prepare("SELECT id,description FROM tool WHERE output=? AND id>? ORDER BY id LIMIT ?"),
      dropBackend: db.prepare("DELETE FROM backend WHERE id=?"),
      backends: db.prepare("SELECT id FROM backend"),
      prune: db.prepare(`DELETE FROM schema_node AS s WHERE NOT EXISTS(SELECT 1 FROM tool WHERE input=s.id)
        AND NOT EXISTS(SELECT 1 FROM tool WHERE output=s.id) RETURNING id`),
    }
  }

  async publish(backend: string, tools: Tool[]) {
    if (this.path === ":memory:") {
      this.replace(backend, tools)
      return
    }
    // SHA calculation, schema compilation and the SQLite write transaction run off the HTTP thread.
    const worker = new Worker(new URL("./publish.ts", import.meta.url), {
      workerData: { path: this.path, backend, tools }
    })
    const retired = await new Promise<string[]>((resolve, reject) => {
      worker.once("message", resolve)
      worker.once("error", reject)
      worker.once("exit", code => reject(Error("Catalog publisher exited with code " + code)))
    })
    for (const id of retired) this.validators.delete(id)
  }

  replace(backend: string, tools: Tool[]) {
    if (!validName(backend)) throw Error("Invalid backend ID")
    const schemas = new Map<string, Schema>()
    const checks = new Map<string, ValidateFunction>()
    const ids = new Set<string>()
    const intern = (schema: Schema) => {
      if (!object(schema)) throw Error("Expected a JSON Schema object")
      const id = fingerprint(schema)
      if (!schemas.has(id)) {
        schemas.set(id, schema)
        if (!this.validators.has(id)) checks.set(id, compile(schema))
      }
      return id
    }
    const rows = tools.map(tool => {
      if (!validName(tool.name) || typeof tool.description !== "string" || ids.has(tool.name)) {
        throw Error("Invalid or duplicate tool in " + backend)
      }
      ids.add(tool.name)
      return [backend + ":" + tool.name, backend, tool.name, tool.description,
        intern(tool.inputSchema), tool.outputSchema === undefined ? null : intern(tool.outputSchema)] as const
    })

    const sql = this.statements
    this.db.exec("BEGIN IMMEDIATE")
    try {
      sql.addBackend.run(backend)
      sql.clear.run(backend)
      for (const [id, schema] of schemas) sql.addSchema.run(id, JSON.stringify(schema))
      for (const row of rows) sql.addTool.run(...row)
      const stale = sql.prune.all()
      this.db.exec("COMMIT")
      for (const row of stale) this.validators.delete(String(row.id))
      for (const [id, check] of checks) this.validators.set(id, check)
      return stale.map(row => String(row.id))
    } catch (e) {
      this.db.exec("ROLLBACK")
      throw e
    }
  }

  retain(backends: ReadonlySet<string>) {
    this.db.exec("BEGIN IMMEDIATE")
    try {
      for (const row of this.statements.backends.all()) {
        if (!backends.has(String(row.id))) this.statements.dropBackend.run(row.id)
      }
      const stale = this.statements.prune.all()
      this.db.exec("COMMIT")
      for (const row of stale) this.validators.delete(String(row.id))
    } catch (e) {
      this.db.exec("ROLLBACK")
      throw e
    }
  }

  list(after = "", limit = 50, backend?: string) {
    if (backend === undefined) return this.statements.all.all(after, limit)
    return this.statements.owned.all(backend, after, limit)
  }

  neighbors(hash: string, direction: Direction, after = "", limit = 50) {
    return this.statements[direction].all(hash, after, limit)
  }

  route(id: string): Route {
    const row = this.statements.route.get(id)
    if (!row) throw new ApiError(404, "Unknown tool")
    return row as unknown as Route
  }

  dispatch(id: string) {
    const route = this.route(id)
    const input = this.validators.get(route.input)
    const output = route.output ? this.validators.get(route.output) : undefined
    if (input && (!route.output || output)) return { route, input, output }

    // A publisher can replace a route between reads. Rejoin both bodies in one snapshot on a cache miss.
    const row = this.statements.describe.get(id)
    if (!row) throw new ApiError(404, "Unknown tool")
    const load = (hash: string, json: string) => {
      let check = this.validators.get(hash)
      if (!check) {
        check = compile(JSON.parse(json))
        this.validators.set(hash, check)
      }
      return check
    }
    return {
      route: row as unknown as Route,
      input: load(String(row.input), String(row.inputBody)),
      output: row.output ? load(String(row.output), String(row.outputBody)) : undefined
    }
  }

  describe(id: string) {
    const row = this.statements.describe.get(id)
    if (!row) throw new ApiError(404, "Unknown tool")
    return {
      id: row.id, backend: row.backend, name: row.name, description: row.description,
      inputSchemaId: row.input, inputSchema: JSON.parse(String(row.inputBody)),
      ...(row.output ? { outputSchemaId: row.output, outputSchema: JSON.parse(String(row.outputBody)) } : {})
    }
  }

  close() { this.db.close() }
}

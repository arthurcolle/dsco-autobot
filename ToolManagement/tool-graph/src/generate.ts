import { randomUUID } from "node:crypto"
import { readFileSync, renameSync, rmSync, writeFileSync } from "node:fs"
import { basename, dirname, join, resolve } from "node:path"
import ts from "typescript"
import * as tjs from "typescript-json-schema"
import type { Tool } from "./types.ts"

// Materialize utility types only for the build. The service module is never executed.
export function generate(filename: string): Tool[] {
  const path = resolve(filename)
  const source = ts.createSourceFile(path, readFileSync(path, "utf8"), ts.ScriptTarget.Latest, true)
  const functions = source.statements.filter(ts.isFunctionDeclaration)
  const entries = functions.filter(fn => ts.getJSDocTags(fn).some(tag => tag.tagName.text === "tool"))
    .map(fn => {
      if (!fn.name || !fn.modifiers?.some(m => m.kind === ts.SyntaxKind.ExportKeyword) ||
          fn.modifiers.some(m => m.kind === ts.SyntaxKind.DefaultKeyword) ||
          fn.typeParameters || !fn.body || fn.parameters.length !== 1 ||
          functions.some(other => other !== fn && other.name?.text === fn.name?.text) ||
          fn.parameters[0].questionToken || fn.parameters[0].dotDotDotToken || fn.parameters[0].initializer) {
        throw Error("@tool requires a named exported function with one required object argument")
      }
      const doc = ts.getJSDocCommentsAndTags(fn).find(ts.isJSDoc)
      return { name: fn.name.text, description: ts.getTextOfJSDocComment(doc?.comment) ?? "" }
    })
  if (!entries.length) throw Error("No exported @tool functions in " + path)
  const scratch = join(dirname(path), ".tool-types-" + randomUUID() + ".ts")
  try {
    const lines = ["import type * as endpoints from " + JSON.stringify("./" + basename(path))]
    for (const [i, {name}] of entries.entries()) {
      lines.push("export type ToolInput" + i + " = Parameters<typeof endpoints." + name + ">[0]",
        "export type ToolOutput" + i + " = Awaited<ReturnType<typeof endpoints." + name + ">>")
    }
    writeFileSync(scratch, lines.join("\n"))
    const config = ts.findConfigFile(dirname(path), ts.sys.fileExists)
    if (!config) throw Error("A tsconfig.json is required for contract generation")
    const program = tjs.programFromConfig(config, [scratch])
    const generator = tjs.buildGenerator(program, {
      required: true, noExtraProps: true, rejectDateType: true, ref: true
    }, [scratch])
    if (!generator) throw Error("Could not type-check tool signatures")
    return entries.map((entry, i) => {
      const inputSchema = generator.getSchemaForSymbol("ToolInput" + i)
      const outputSchema = generator.getSchemaForSymbol("ToolOutput" + i)
      if (inputSchema.type !== "object") throw Error(entry.name + " needs an object input")
      return { ...entry, inputSchema, outputSchema }
    })
  } finally {
    rmSync(scratch, { force: true })
  }
}

if (import.meta.main) {
  const [source, dest] = process.argv.slice(2)
  if (!source || !dest) throw Error("Usage: npm run generate -- <endpoints.ts> <manifest.json>")
  const manifest = generate(source)
  const staging = dest + "." + randomUUID()
  try {
    writeFileSync(staging, JSON.stringify(manifest, null, 2) + "\n")
    renameSync(staging, dest)
  } finally {
    rmSync(staging, { force: true })
  }
}

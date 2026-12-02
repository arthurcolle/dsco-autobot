import { createHash } from "node:crypto"
import { Ajv, type ValidateFunction } from "ajv"
import { Ajv2020 } from "ajv/dist/2020.js"
import formats from "ajv-formats"
import { object, type Schema } from "./types.ts"

function canonical(value: unknown): string {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]"
  if (!object(value)) return JSON.stringify(value)
  return "{" + Object.keys(value).sort()
    .map(k => JSON.stringify(k) + ":" + canonical(value[k])).join(",") + "}"
}

export function fingerprint(schema: Schema): string {
  return createHash("sha256").update(canonical(schema)).digest("hex")
}

const options = {
  strictSchema: true, strictTypes: false, strictRequired: false, allowUnionTypes: true,
  ownProperties: true, addUsedSchema: false
}
const draft7 = new Ajv(options)
const draft2020 = new Ajv2020(options)
formats.default(draft7)
formats.default(draft2020)

export function compile(schema: Schema): ValidateFunction {
  const dialect = schema.$schema
  const compiler = !dialect || dialect === "https://json-schema.org/draft/2020-12/schema" ? draft2020 : draft7
  // Validators retain their local references. Catalog owns their lifetimes and hashes.
  try {
    return compiler.compile(schema)
  } finally {
    compiler.removeSchema(schema)
  }
}

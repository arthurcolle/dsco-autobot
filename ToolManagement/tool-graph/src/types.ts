import type { AnySchemaObject } from "ajv"

export type Schema = AnySchemaObject
export interface Tool {
  name: string
  description: string
  inputSchema: Schema
  outputSchema?: Schema
}

export interface Backend {
  id: string
  list(): Promise<Tool[]>
  call(name: string, args: Record<string, unknown>, expectsOutput: boolean): Promise<unknown>
}

export class ApiError extends Error {
  readonly status: number
  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}

export function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
}

export function validName(name: unknown): name is string {
  return typeof name === "string" && /^[a-zA-Z0-9_.-]{1,128}$/.test(name)
}

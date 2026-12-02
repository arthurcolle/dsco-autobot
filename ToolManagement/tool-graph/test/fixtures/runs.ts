interface Run {
  id: string
  state: "running" | "finished"
  counts: number[]
}

/** Read a run by ID. @tool */
export async function get_run(input: { id: string, verbose?: boolean }): Promise<Run | null> {
  return input.verbose ? { id: input.id, state: "running", counts: [1] } : null
}

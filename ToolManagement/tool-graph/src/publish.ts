import { parentPort, workerData } from "node:worker_threads"
import { Catalog } from "./catalog.ts"

const graph = new Catalog(workerData.path)
try {
  parentPort!.postMessage(graph.replace(workerData.backend, workerData.tools))
} finally {
  graph.close()
}

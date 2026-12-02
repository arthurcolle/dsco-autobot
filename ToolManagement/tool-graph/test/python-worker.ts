import { spawn } from "node:child_process"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { delimiter, join, resolve } from "node:path"

export async function pythonWorker(app: string, lifespan: "on" | "off", env: Record<string, string> = {}) {
  const dir = mkdtempSync(join(tmpdir(), "tool-graph-worker-"))
  const root = resolve(import.meta.dirname, "../..")
  const worker = spawn(process.env.PYTHON ?? "python", ["-m", "uvicorn", app,
    "--host", "127.0.0.1", "--port", "0", "--lifespan", lifespan, "--no-access-log"], {
    cwd: dir, env: { ...process.env, PYTHONPATH: [root, join(root, "src"), import.meta.dirname].join(delimiter),
      BACKEND_BEARER_TOKEN: "test-worker", NATIVE_MCP_REQUIRE_BEARER: "1", REGISTRY_URL: "http://127.0.0.1:1", NO_PROXY: "*", no_proxy: "*", ...env },
    stdio: ["ignore", "ignore", "pipe"]
  })
  const ended = new Promise<void>(resolve => worker.once("close", () => resolve()))
  async function stop() {
    worker.kill()
    await ended
    rmSync(dir, { recursive: true, force: true })
  }
  try {
    const port = await new Promise<string>((resolve, reject) => {
      let log = ""
      const timeout = setTimeout(() => reject(Error("Python worker startup timed out: " + log)), 12000)
      void ended.then(() => { clearTimeout(timeout); reject(Error("Worker exited: " + log)) })
      worker.once("error", reject)
      worker.stderr.on("data", chunk => {
        if (process.env.DEBUG_TEST) process.stderr.write(chunk)
        log = (log + chunk.toString()).slice(-8000)
        const match = /Uvicorn running on http:\/\/127\.0\.0\.1:(\d+)/.exec(log)
        if (match) { clearTimeout(timeout); resolve(match[1]) }
      })
    })
    return { url: "http://127.0.0.1:" + port, stop }
  } catch (error) {
    await stop()
    throw error
  }
}

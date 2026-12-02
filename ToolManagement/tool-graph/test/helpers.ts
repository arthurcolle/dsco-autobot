import { once } from "node:events"
import type { Server } from "node:http"
import type { AddressInfo } from "node:net"

export async function listen(server: Server) {
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  return "http://127.0.0.1:" + (server.address() as AddressInfo).port
}

export function close(server: Server) {
  return new Promise<void>((resolve, reject) => server.close(err => err ? reject(err) : resolve()))
}

export function request(url: string, path: string, payload?: unknown) {
  return fetch(url + path, {
    method: payload === undefined ? "GET" : "POST",
    headers: { authorization: "Bearer test-client", "content-type": "application/json" },
    body: payload === undefined ? undefined : JSON.stringify(payload)
  })
}

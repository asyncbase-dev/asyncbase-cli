#!/usr/bin/env bun
// @asyncbase/cli — AsyncBase CLI.
//
// Commands:
//   asyncbase init              — scaffold a starter project (package.json +
//                                  .env.example + hello.ts)
//   asyncbase send <queue> <json-payload>  — quick one-shot enqueue
//   asyncbase tail <queue>      — subscribe + pretty-print messages
//   asyncbase queues list       — list active queues (scans Redis via API)
//   asyncbase dlq list <queue>  — list DLQ entries
//   asyncbase dlq redrive <q>   — redrive DLQ
//   asyncbase help              — print help
//
// Reads ASYNCBASE_API_KEY + ASYNCBASE_API_URL from env.

import { AsyncBaseError, Queue, type ConsumedMessage } from "@asyncbase/sdk"
import { mkdir, writeFile } from "node:fs/promises"
import { existsSync } from "node:fs"
import path from "node:path"

type Cmd = (args: string[]) => Promise<number>

// ─── helpers ──────────────────────────────────────────────────

const c = {
  green: (s: string) => `\x1b[32m${s}\x1b[0m`,
  red: (s: string) => `\x1b[31m${s}\x1b[0m`,
  yellow: (s: string) => `\x1b[33m${s}\x1b[0m`,
  cyan: (s: string) => `\x1b[36m${s}\x1b[0m`,
  dim: (s: string) => `\x1b[2m${s}\x1b[0m`,
  bold: (s: string) => `\x1b[1m${s}\x1b[0m`,
}

function die(msg: string, code = 1): never {
  process.stderr.write(`${c.red("✗")} ${msg}\n`)
  process.exit(code)
}

function getApiKey(): string {
  const key = process.env.ASYNCBASE_API_KEY
  if (!key) {
    die("ASYNCBASE_API_KEY env var is required. `export ASYNCBASE_API_KEY=sk_test_...`")
  }
  return key
}

function getBaseUrl(): string {
  return process.env.ASYNCBASE_API_URL ?? "http://localhost:3000"
}

function client(): Queue {
  return new Queue(getApiKey(), { baseUrl: getBaseUrl() })
}

// ─── commands ─────────────────────────────────────────────────

const help: Cmd = async () => {
  process.stdout.write(`${c.bold("asyncbase")} ${c.dim("v0.0.1")}  — async primitives CLI

${c.bold("Usage")}
  asyncbase <command> [args]

${c.bold("Commands")}
  init                         Scaffold a starter project in the cwd
  send <queue> <json-payload>  Enqueue a message
  tail <queue>                 Subscribe + print messages (Ctrl-C to exit)
  queues list                  List active queues for this tenant
  dlq list <queue>             List DLQ entries
  dlq redrive <queue>          Redrive DLQ back to stream
  help                         Show this message

${c.bold("Environment")}
  ASYNCBASE_API_KEY     sk_(test|live)_...  (required)
  ASYNCBASE_API_URL     default: http://localhost:3000

${c.bold("Examples")}
  asyncbase send emails '{"to":"user@example.com"}'
  asyncbase tail emails
  asyncbase dlq redrive emails
`)
  return 0
}

// ─── init ─────────────────────────────────────────────────────
const init: Cmd = async () => {
  const cwd = process.cwd()
  const files: Record<string, string> = {
    "package.json": JSON.stringify(
      {
        name: path.basename(cwd),
        version: "0.0.1",
        private: true,
        type: "module",
        scripts: {
          start: "node --env-file=.env hello.ts",
        },
        dependencies: {
          "@asyncbase/sdk": "^0.0.1",
        },
      },
      null,
      2,
    ) + "\n",
    ".env.example":
      "ASYNCBASE_API_KEY=sk_test_replace_me\nASYNCBASE_API_URL=http://localhost:3000\n",
    "hello.ts": `// AsyncBase starter — send + consume
import { Queue } from "@asyncbase/sdk"

const q = new Queue(process.env.ASYNCBASE_API_KEY!, {
  baseUrl: process.env.ASYNCBASE_API_URL,
})

// Send one message
const res = await q.send("emails", { to: "user@example.com", template: "welcome" })
console.log("sent", res.id)

// Pull one batch and ack
const batch = await q.pull("emails", { group: "worker-1", waitSeconds: 5 })
for (const msg of batch) {
  console.log("got", msg.id, msg.payload)
  await msg.ack()
}
`,
    ".gitignore": "node_modules\n.env\nbun.lockb\npackage-lock.json\n",
  }

  for (const [name, content] of Object.entries(files)) {
    const p = path.join(cwd, name)
    if (existsSync(p)) {
      process.stdout.write(`${c.yellow("↷")} skip ${name} (exists)\n`)
      continue
    }
    await mkdir(path.dirname(p), { recursive: true })
    await writeFile(p, content, "utf8")
    process.stdout.write(`${c.green("✓")} wrote ${name}\n`)
  }

  process.stdout.write(`\n${c.bold("Next")}
  cp .env.example .env         # fill in ASYNCBASE_API_KEY
  bun install                  # or npm install
  bun run start                # send + pull a test message
\n`)
  return 0
}

// ─── send ─────────────────────────────────────────────────────
const send: Cmd = async (args) => {
  const [queue, payloadArg] = args
  if (!queue || !payloadArg) {
    die("usage: asyncbase send <queue> <json-payload>")
  }
  let payload: Record<string, unknown>
  try {
    payload = JSON.parse(payloadArg) as Record<string, unknown>
  } catch {
    die(`payload is not valid JSON: ${payloadArg}`)
  }
  const q = client()
  try {
    const res = await q.send(queue, payload)
    process.stdout.write(`${c.green("✓")} ${res.id} ${c.dim(`(enqueued_at=${res.enqueued_at})`)}\n`)
    return 0
  } catch (err) {
    if (err instanceof AsyncBaseError) die(`[${err.code}] ${err.message} — ${err.docs}`)
    throw err
  }
}

// ─── tail ─────────────────────────────────────────────────────
const tail: Cmd = async (args) => {
  const [queue] = args
  if (!queue) die("usage: asyncbase tail <queue>")
  const q = client()
  const ac = new AbortController()
  process.on("SIGINT", () => ac.abort())

  const group = process.env.ASYNCBASE_CLI_GROUP ?? `cli-${process.pid}`
  process.stderr.write(`${c.dim(`tailing ${queue} (group=${group}) — Ctrl-C to exit`)}\n`)

  try {
    for await (const msg of q.consume(queue, {
      group,
      waitSeconds: 10,
      signal: ac.signal,
    })) {
      printMsg(msg)
      await msg.ack()
    }
  } catch (err) {
    if (ac.signal.aborted) {
      process.stderr.write(`${c.dim("tail stopped")}\n`)
      return 0
    }
    if (err instanceof AsyncBaseError) die(`[${err.code}] ${err.message}`)
    throw err
  }
  return 0
}

function printMsg(msg: ConsumedMessage): void {
  const payload = JSON.stringify(msg.payload)
  const truncated = payload.length > 200 ? payload.slice(0, 200) + "…" : payload
  process.stdout.write(
    `${c.dim(msg.enqueued_at)} ${c.green(msg.id)} ${c.dim(`attempt=${msg.attempt}`)} ${truncated}\n`,
  )
}

// ─── queues list ──────────────────────────────────────────────
const queuesList: Cmd = async () => {
  const q = client()
  // No dedicated list endpoint yet — hit /health to verify auth works.
  // In Step 16+, /v1/queues exists. For MVP print a hint.
  const res = await fetch(`${getBaseUrl()}/health`, {
    headers: { Authorization: `Bearer ${getApiKey()}` },
  })
  const data = (await res.json()) as { status?: string }
  process.stdout.write(
    `${c.dim("queues list — not yet a dedicated endpoint; API health:")} ${c.cyan(String(data.status ?? "unknown"))}\n`,
  )
  return 0
}

// ─── dlq list / redrive ───────────────────────────────────────
const dlqList: Cmd = async (args) => {
  const [queue] = args
  if (!queue) die("usage: asyncbase dlq list <queue>")
  const url = `${getBaseUrl()}/v1/queues/${encodeURIComponent(queue)}/dlq?limit=50`
  const res = await fetch(url, { headers: { Authorization: `Bearer ${getApiKey()}` } })
  if (!res.ok) {
    const body = await res.text()
    die(`HTTP ${res.status}: ${body}`)
  }
  const data = (await res.json()) as { total: number; returned: number; messages: unknown[] }
  process.stdout.write(
    `${c.bold(`DLQ for ${queue}:`)} total=${data.total} showing=${data.returned}\n`,
  )
  for (const m of data.messages) {
    process.stdout.write(JSON.stringify(m) + "\n")
  }
  return 0
}

const dlqRedrive: Cmd = async (args) => {
  const [queue] = args
  if (!queue) die("usage: asyncbase dlq redrive <queue>")
  const url = `${getBaseUrl()}/v1/queues/${encodeURIComponent(queue)}/dlq/redrive`
  const res = await fetch(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${getApiKey()}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ batch: 1000 }),
  })
  if (!res.ok) {
    const body = await res.text()
    die(`HTTP ${res.status}: ${body}`)
  }
  const data = (await res.json()) as {
    redriven: number
    remaining: number
    message_ids: string[]
  }
  process.stdout.write(
    `${c.green("✓")} redriven=${data.redriven} remaining=${data.remaining}\n`,
  )
  return 0
}

// ─── main ─────────────────────────────────────────────────────

async function main(): Promise<number> {
  const [, , cmd, ...rest] = process.argv
  if (!cmd || cmd === "help" || cmd === "-h" || cmd === "--help") {
    return help([])
  }

  const handlers: Record<string, Cmd> = {
    init,
    send,
    tail,
  }

  // Two-level commands: `queues list`, `dlq list`, `dlq redrive`
  if (cmd === "queues" && rest[0] === "list") {
    return queuesList(rest.slice(1))
  }
  if (cmd === "dlq" && rest[0] === "list") {
    return dlqList(rest.slice(1))
  }
  if (cmd === "dlq" && rest[0] === "redrive") {
    return dlqRedrive(rest.slice(1))
  }

  const handler = handlers[cmd]
  if (!handler) {
    process.stderr.write(`${c.red("✗")} unknown command: ${cmd}\n\n`)
    await help([])
    return 2
  }
  return handler(rest)
}

main().then(
  (code) => process.exit(code),
  (err) => {
    process.stderr.write(`${c.red("✗")} ${(err as Error).message ?? err}\n`)
    process.exit(1)
  },
)

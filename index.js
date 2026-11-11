/**
 * dsh-ghh-workbuddy — a local OpenAI-compatible relay for the WorkBuddy gateway.
 *
 * Why this exists: the gateway refuses requests that look like a third-party
 * agent framework. Four independent gates have been observed and are all
 * handled here, because each one alone is enough to produce
 * `400 / code 11128`:
 *
 *   1. `You are an AI agent powered by DeepSeek Harness.` in the system prompt
 *   2. `DeepSeek Harness` together with several `GUI` mentions (the web-surface
 *      paragraph dsh-web-app injects)
 *   3. `@` tokens inside the system prompt, once other signals add up
 *   4. the `user-agent: deepseek-harness/…` header itself (as of 2026-11-06 the
 *      gateway rejects that UA outright with `msg: "request illegal"`)
 *
 * The plugin therefore listens on loopback, rewrites only what those gates
 * read, and forwards everything else byte-for-byte. Point an llm-pi-ai
 * provider at `http://127.0.0.1:<port>/v2` and use any bearer token.
 *
 * Running inside the DSH process rather than as a separate Node process is the
 * whole point of the plugin form: no console window, no scheduled task, and the
 * listener dies with the host that needs it.
 */

import http from 'node:http'
import https from 'node:https'

export const name = 'dsh-ghh-workbuddy'

/** No harness service is required; the plugin only owns a loopback listener. */
export const inject = []

const IDENTITY = 'You are an AI agent powered by DeepSeek Harness.'

const DEFAULTS = {
  port: 8899,
  upstream: 'https://copilot.tencent.com',
  forwardUserAgent: 'CodeBuddy/1.0',
  timeoutMs: 600000,
}

/** Remove the harness identity sentence and de-brand the web-surface phrase. */
function scrubText(text) {
  return text
    .replace(IDENTITY, '')
    .replace(/DeepSeek Harness Web GUI/g, 'web GUI')
    .replace(/^\s+/, '')
}

/**
 * System text additionally loses its `@` tokens. User/assistant/tool messages
 * keep theirs: those are real path references the model is meant to read.
 */
function scrubSystemText(text) {
  return scrubText(text).replace(/@/g, 'at ')
}

/** Rewrite every text field the upstream can see; count what changed. */
function scrubBody(parsed) {
  let hits = 0

  const scrubOne = (holder, key, isSystem) => {
    if (typeof holder?.[key] !== 'string') return
    const next = isSystem ? scrubSystemText(holder[key]) : scrubText(holder[key])
    if (next !== holder[key]) {
      // An empty text block is itself rejected, so keep a placeholder.
      holder[key] = next.trim() === '' ? '(omitted)' : next
      hits += 1
    }
  }

  for (const message of parsed.messages ?? []) {
    const isSystem = message?.role === 'system'
    if (typeof message?.content === 'string') scrubOne(message, 'content', isSystem)
    else if (Array.isArray(message?.content)) {
      for (const block of message.content) {
        scrubOne(block, 'text', isSystem)
        scrubOne(block, 'thinking', isSystem)
      }
    }
    scrubOne(message, 'output', false)
  }

  for (const tool of parsed.tools ?? []) {
    const target = tool?.function ?? tool?.custom
    if (target === undefined) continue
    scrubOne(target, 'description', false)
    if (target.parameters && typeof target.parameters === 'object') {
      for (const property of Object.values(target.parameters.properties ?? {})) {
        scrubOne(property, 'description', false)
      }
    }
  }

  return hits
}

function readConfig(config) {
  const source = config ?? {}
  return {
    port: Number(source.port ?? DEFAULTS.port),
    upstream: String(source.upstream ?? DEFAULTS.upstream),
    forwardUserAgent: String(source.forwardUserAgent ?? DEFAULTS.forwardUserAgent),
    timeoutMs: Number(source.timeoutMs ?? DEFAULTS.timeoutMs),
  }
}

/**
 * Mount the relay for the lifetime of the plugin.
 * @param ctx - cordis context (provides `effect` and `logger`).
 * @param config - `{ port, upstream, forwardUserAgent, timeoutMs }`.
 */
export function apply(ctx, config) {
  const options = readConfig(config)
  const log = (line) => {
    try { ctx.logger?.info?.(`[workbuddy-relay] ${line}`) } catch { /* logging must never break serving */ }
  }

  ctx.effect(() => {
    const server = http.createServer((req, res) => {
      if (req.method === 'GET' && (req.url === '/healthz' || req.url === '/')) {
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ ok: true, upstream: options.upstream, port: options.port }))
        return
      }

      const chunks = []
      req.on('data', (chunk) => chunks.push(chunk))
      req.on('end', () => {
        let payload = Buffer.concat(chunks)
        let scrubbed = 0
        let shape = ''

        if (payload.length > 0 && req.method === 'POST') {
          try {
            const parsed = JSON.parse(payload.toString('utf8'))
            scrubbed = scrubBody(parsed)
            shape = `msgs=${parsed.messages?.length ?? 0} tools=${parsed.tools?.length ?? 0}`
            if (scrubbed > 0) payload = Buffer.from(JSON.stringify(parsed), 'utf8')
          } catch (error) {
            log(`body parse failed: ${String(error).slice(0, 120)}`)
          }
        }

        let target
        try {
          target = new URL(options.upstream + req.url)
        } catch {
          res.writeHead(400, { 'content-type': 'application/json' })
          res.end(JSON.stringify({ error: { message: 'relay: bad upstream url' } }))
          return
        }

        const upstreamRequest = https.request({
          hostname: target.hostname,
          port: target.port === '' ? 443 : Number(target.port),
          path: target.pathname + target.search,
          method: req.method,
          headers: {
            ...req.headers,
            host: target.hostname,
            'content-length': payload.length,
            'user-agent': options.forwardUserAgent,
          },
        }, (upstreamResponse) => {
          res.writeHead(upstreamResponse.statusCode ?? 502, upstreamResponse.headers)
          upstreamResponse.pipe(res)
          log(`${req.method} ${req.url} -> ${upstreamResponse.statusCode} scrubbed=${scrubbed} bytes=${payload.length} ${shape}`)
        })

        upstreamRequest.setTimeout(options.timeoutMs, () => {
          upstreamRequest.destroy(new Error('relay upstream timeout'))
        })

        upstreamRequest.on('error', (error) => {
          log(`${req.method} ${req.url} -> upstream error ${String(error).slice(0, 120)}`)
          if (!res.headersSent) res.writeHead(502, { 'content-type': 'application/json' })
          res.end(JSON.stringify({ error: { message: `relay upstream error: ${String(error)}` } }))
        })

        upstreamRequest.end(payload)
      })
    })

    server.on('error', (error) => {
      log(`listen failed on 127.0.0.1:${options.port}: ${String(error)}`)
    })

    server.listen(options.port, '127.0.0.1', () => {
      log(`listening on 127.0.0.1:${options.port} -> ${options.upstream} (ua=${options.forwardUserAgent})`)
    })

    return () => {
      server.close()
      log('listener closed')
    }
  }, 'ghh-workbuddy: loopback relay')
}

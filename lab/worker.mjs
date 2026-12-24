import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer, request } from 'node:http';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

const host = '127.0.0.1';
const faults = new Set(['ok', 'offline', 'lost', 'timeout']);

function valid(event) {
  return Number.isSafeInteger(event?.id) && event.id > 0 &&
    event.centavos === 4200 && Object.keys(event).length === 2;
}

// Each worker owns a local ledger. The socket and the fault controls are
// disposable, but a successful charge must survive closing and reopening it.
export async function startWorker(dir, dedupe = true) {
  if (typeof dedupe !== 'boolean') throw new TypeError('INVALID_DEDUPE');
  const token = randomUUID();
  const db = new DatabaseSync(join(dir, 'worker.sqlite'));
  const active = new Map();
  let charge;
  const server = createServer(async (req, res) => {
    const trace = active.get(req.headers['x-attempt']);
    if (!trace || req.headers.authorization !== token ||
        req.method !== 'POST' || req.url !== '/charge') {
      res.writeHead(403).end();
      return;
    }
    try {
      let body = '';
      for await (const chunk of req) body += chunk;
      const event = JSON.parse(body);
      if (!valid(event)) throw new Error('INVALID_EVENT');
      if (trace.fault === 'offline') return res.writeHead(503).end();
      // Never schedule a delayed charge after the timeout.
      if (trace.fault === 'timeout') return;
      charge.run(event.id, Number(dedupe), event.id);
      if (trace.fault === 'lost') {
        trace.committed = true;
        res.destroy();
        return;
      }
      res.writeHead(204).end();
    } catch (error) {
      trace.error = error;
      res.writeHead(500).end();
    }
  });

  try {
    db.exec('CREATE TABLE IF NOT EXISTS charges (id INTEGER NOT NULL) STRICT');
    // One SQLite statement per effect, including its idempotency check.
    charge = db.prepare(`INSERT INTO charges(id) SELECT ?
      WHERE ? = 0 OR NOT EXISTS (SELECT 1 FROM charges WHERE id = ?)`);
    server.listen(0, host);
    await once(server, 'listening');
  } catch (error) {
    db.close();
    throw error;
  }
  const { port } = server.address();
  let closing;
  function close() {
    if (!closing) {
      closing = new Promise((resolve, reject) => {
        server.close(error => error ? reject(error) : resolve());
        server.closeAllConnections();
      }).finally(() => db.close());
    }
    return closing;
  }

  async function send(event, fault = 'ok') {
    if (!valid(event) || !faults.has(fault)) throw new TypeError('INVALID_REQUEST');
    const attempt = randomUUID();
    const trace = { fault };
    const timeout = new Error('WORKER_TIMEOUT');
    active.set(attempt, trace);
    try {
      return await new Promise((resolve, reject) => {
        const req = request({
          host, port, path:'/charge', method:'POST', agent:false,
          headers:{ authorization:token, 'x-attempt':attempt }
        }, res => {
          res.on('error', reject);
          res.on('end', () => {
            if (trace.error) reject(trace.error);
            else if (res.statusCode === 204) resolve('ok');
            else if (res.statusCode === 503) resolve('offline');
            else reject(new Error('UNEXPECTED_HTTP_STATUS'));
          });
          res.resume();
        });
        req.on('error', error => {
          if (error === timeout && fault === 'timeout') resolve('timeout');
          else if (trace.committed && error.code === 'ECONNRESET') resolve('lost');
          else if (closing && error.code === 'ECONNREFUSED') resolve('down');
          else reject(error);
        });
        req.setTimeout(fault === 'timeout' ? 80 : 5000, () => req.destroy(timeout));
        req.end(JSON.stringify({id:event.id,centavos:event.centavos}));
      });
    } finally {
      active.delete(attempt);
    }
  }
  function effects() {
    return db.prepare('SELECT id FROM charges ORDER BY rowid').all().map(row => row.id);
  }
  return { send, effects, close };
}

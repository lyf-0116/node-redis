import { strict as assert } from 'node:assert';
import net from 'node:net';
import { spawn, spawnSync } from 'node:child_process';
import testUtils, { GLOBAL } from '../test-utils';
import { createClient } from '../../';
import type { BatchWriteResult } from './batch-write';

describe('Client batchWrite', () => {
  testUtils.testWithClient(
    'adjudicates every position when three commands are rejected',
    async client => {
      const namespace = `bw-pos-${Date.now()}`;
      await client.sAdd(`${namespace}:guard`, 'wrong-type-member');

      const size = 24;
      const rejected = new Set([3, 11, 20]);
      const entries: Array<Array<string>> = [];
      for (let index = 0; index < size; index += 1) {
        if (rejected.has(index)) {
          entries.push(['INCR', `${namespace}:guard`]);
        } else if (index % 2 === 0) {
          entries.push(['INCR', `${namespace}:counter:${index % 4}`]);
        } else {
          entries.push(['SADD', `${namespace}:set:${index}`, `member-${index}`]);
        }
      }

      const result = await client.batchWrite(entries);
      assert.equal(result.status, 'partial');
      assert.equal(result.size, size);
      assert.equal(result.serverErrorCount, 3);
      assert.equal(result.fulfilledCount, size - 3);
      assert.equal(result.unknownCount, 0);
      assert.equal(result.interrupted, false);

      for (let index = 0; index < size; index += 1) {
        const entryResult = result.results[index];
        assert.equal(entryResult.index, index, `position ${index} keeps its index`);
        if (rejected.has(index)) {
          assert.equal(entryResult.state, 'server-error', `position ${index} is a server error`);
          assert.equal(entryResult.serverRejected, true);
          assert.match(entryResult.error?.message ?? '', /WRONGTYPE/);
        } else {
          assert.equal(entryResult.state, 'fulfilled', `position ${index} succeeds`);
          assert.equal(entryResult.serverRejected, false);
          assert.equal(entryResult.error, undefined);
        }
      }

      const counterSum = (await Promise.all(
        Array.from({ length: 4 }, (_, sku) => client.get(`${namespace}:counter:${sku}`))
      )).map(value => Number(value ?? 0)).reduce((sum, value) => sum + value, 0);
      const expectedCounterIncrements = [...Array(size).keys()]
        .filter(index => index % 2 === 0 && !rejected.has(index)).length;
      assert.equal(counterSum, expectedCounterIncrements);
      for (const index of [...Array(size).keys()].filter(i => i % 2 === 1 && !rejected.has(i))) {
        assert.equal(await client.sCard(`${namespace}:set:${index}`), 1);
      }
    },
    GLOBAL.SERVERS.OPEN
  );

  testUtils.testWithClient(
    'idempotency key makes a full replay apply counters and sets only once',
    async client => {
      const namespace = `bw-idem-${Date.now()}`;
      const key = `batch-${namespace}`;
      const entries: Array<Array<string>> = [
        ['INCR', `${namespace}:counter`],
        ['SADD', `${namespace}:set`, 'order-1'],
        ['SADD', `${namespace}:set`, 'order-2']
      ];

      const first = await client.batchWrite(entries, { idempotencyKey: key });
      assert.equal(first.status, 'fulfilled');
      assert.equal(first.fulfilledCount, 3);

      const replay = await client.batchWrite(entries, { idempotencyKey: key });
      assert.equal(replay.status, 'fulfilled');
      assert.equal(replay.fulfilledCount, 3);

      assert.equal(await client.get(`${namespace}:counter`), '1');
      assert.equal(await client.sCard(`${namespace}:set`), 2);
    },
    GLOBAL.SERVERS.OPEN
  );
});

const hasLocalRedisBinary = spawnSync('redis-server', ['--version'], { encoding: 'utf8' }).status === 0;

if (hasLocalRedisBinary) {
  describe('Client batchWrite disconnect mid-reply (local redis + cut proxy)', () => {
    let redisChild: ReturnType<typeof spawn> | undefined;
    let redisPort = 0;
    let proxy: CutProxy | undefined;
    let client: ReturnType<typeof createClient> | undefined;

    afterEach(async () => {
      await client?.close().catch(() => {});
      await proxy?.close().catch(() => {});
      redisChild?.kill('SIGTERM');
    });

    it('judges the forwarded prefix by position and marks the half-reply suffix unknown', async function () {
      this.timeout(15000);

      redisPort = await getFreePort();
      redisChild = spawn('redis-server', [
        '--port', String(redisPort),
        '--bind', '127.0.0.1',
        '--save', '',
        '--appendonly', 'no',
        '--protected-mode', 'no'
      ], { stdio: 'ignore' });
      await waitForTcpPort(redisPort);

      const seed = createClient({ socket: { host: '127.0.0.1', port: redisPort }, RESP: 3 });
      seed.on('error', () => {});
      await seed.connect();
      await seed.sAdd('bw-disconnect-guard', 'wrong-type-member');
      await seed.close();

      const size = 12;
      const cutAfter = 4;
      const rejected = new Set([2, 9]);
      const entries: Array<Array<string>> = [];
      for (let index = 0; index < size; index += 1) {
        if (rejected.has(index)) {
          entries.push(['INCR', 'bw-disconnect-guard']);
        } else if (index % 2 === 0) {
          entries.push(['INCR', `bw-disconnect-counter:${index}`]);
        } else {
          entries.push(['SADD', `bw-disconnect-set:${index}`, `member-${index}`]);
        }
      }

      const cutProxy = await startCutProxy(redisPort);
      proxy = cutProxy;
      const batchClient = createClient({
        socket: { host: '127.0.0.1', port: proxy.port },
        RESP: 3,
        reconnectStrategy: () => 50
      });
      batchClient.on('error', () => {});
      client = batchClient;
      await batchClient.connect();
      cutProxy.arm(cutAfter);

      const result: BatchWriteResult = await batchClient.batchWrite(entries, {
        idempotencyKey: 'bw-disconnect-batch'
      });

      assert.equal(result.status, 'interrupted');
      assert.equal(result.interrupted, true);
      assert.equal(result.unknownCount, size - cutAfter);
      assert.equal(result.results.length, size);

      for (let index = 0; index < size; index += 1) {
        const expectedState = index < cutAfter
          ? (rejected.has(index) ? 'server-error' : 'fulfilled')
          : 'unknown';
        assert.equal(
          result.results[index].state,
          expectedState,
          `position ${index}: expected ${expectedState}, got ${result.results[index].state}`
        );
      }
      assert.equal(cutProxy.forwardedLines.length, cutAfter);
      for (let index = 0; index < cutAfter; index += 1) {
        const planIsError = rejected.has(index);
        assert.equal(
          cutProxy.forwardedLineKinds[index],
          planIsError ? 'error' : 'reply',
          `proxy forwarded reply kind at position ${index}`
        );
        if (planIsError) {
          assert.match(cutProxy.forwardedLines[index], /WRONGTYPE/);
        }
      }

      const merged = await result.retry();
      assert.equal(merged.unknownCount, 0);
      assert.equal(merged.serverErrorCount, rejected.size);
      assert.equal(merged.fulfilledCount, size - rejected.size);
      assert.equal(merged.status, 'partial');

      await batchClient.close().catch(() => {});
    });
  });
}

interface CutProxy {
  port: number;
  forwardedLines: Array<string>;
  forwardedLineKinds: Array<'reply' | 'error'>;
  arm: (cutAfter: number) => void;
  close: () => Promise<void>;
}

function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address() as net.AddressInfo;
      server.close(() => resolve(port));
    });
    server.on('error', reject);
  });
}

async function waitForTcpPort(port: number, timeoutMs = 10000): Promise<void> {
  const startedAt = Date.now();
  for (;;) {
    const reachable = await new Promise<boolean>(resolve => {
      const socket = net.connect(port, '127.0.0.1');
      socket.once('connect', () => { socket.destroy(); resolve(true); });
      socket.once('error', () => resolve(false));
      setTimeout(() => { socket.destroy(); resolve(false); }, 300);
    });
    if (reachable) return;
    if (Date.now() - startedAt > timeoutMs) throw new Error(`redis on port ${port} did not start`);
    await new Promise(resolve => setTimeout(resolve, 50));
  }
}

function startCutProxy(targetPort: number): Promise<CutProxy> {
  return new Promise((resolve, reject) => {
    const forwardedLines: Array<string> = [];
    const forwardedLineKinds: Array<'reply' | 'error'> = [];
    const plan: { cutAfter: number; consumed: boolean } = { cutAfter: 0, consumed: true };
    const server = net.createServer(clientSocket => {
      const upstream = net.connect(targetPort, '127.0.0.1');
      let fault: {
        stage: 'count' | 'done';
        forwarded: number;
        buffer: Buffer;
        prefixChunks: Array<Buffer>;
      } | undefined;
      let torn = false;
      const tear = () => {
        if (torn) return;
        torn = true;
        clientSocket.destroy();
        upstream.destroy();
      };
      clientSocket.on('error', tear);
      upstream.on('error', tear);
      clientSocket.on('close', () => upstream.destroy());
      upstream.on('close', () => clientSocket.destroy());
      clientSocket.on('data', data => {
        if (!upstream.destroyed) upstream.write(data);
      });

      const cut = (halfPrefix: Buffer) => {
        if (!fault || fault.stage === 'done') return;
        fault.stage = 'done';
        const payload = Buffer.concat([...fault.prefixChunks, halfPrefix]);
        clientSocket.write(payload, () => setTimeout(tear, 10));
        setTimeout(tear, 300);
      };

      upstream.on('data', chunk => {
        if (fault?.stage === 'done') return;
        if (!fault) {
          if (plan.consumed) {
            clientSocket.write(chunk);
            return;
          }
          fault = { stage: 'count', forwarded: 0, buffer: Buffer.alloc(0), prefixChunks: [] };
        }

        fault.buffer = Buffer.concat([fault.buffer, chunk]);
        let searchFrom = 0;
        while (fault.forwarded < plan.cutAfter) {
          const newline = fault.buffer.indexOf('\r\n', searchFrom);
          if (newline === -1) break;
          const end = newline + 2;
          const line = fault.buffer.subarray(searchFrom, newline).toString('utf8');
          fault.prefixChunks.push(fault.buffer.subarray(searchFrom, end));
          forwardedLines.push(line);
          forwardedLineKinds.push(line.startsWith('-') ? 'error' : 'reply');
          searchFrom = end;
          fault.forwarded += 1;
        }
        fault.buffer = fault.buffer.subarray(searchFrom);

        if (fault.forwarded !== plan.cutAfter || fault.buffer.length === 0) return;
        const halfLength = Math.min(fault.buffer.length, 3);
        let half = fault.buffer.subarray(0, halfLength);
        const carriageReturn = half.indexOf('\r');
        if (carriageReturn !== -1) half = half.subarray(0, carriageReturn);
        if (half.length === 0) half = fault.buffer.subarray(0, 1);
        plan.consumed = true;
        cut(half);
      });
    });

    server.on('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address() as net.AddressInfo;
      resolve({
        port,
        forwardedLines,
        forwardedLineKinds,
        arm(cutAfter: number) {
          plan.cutAfter = cutAfter;
          plan.consumed = false;
        },
        close: () => new Promise<void>(resolveClose => server.close(() => resolveClose()))
      });
    });
  });
}

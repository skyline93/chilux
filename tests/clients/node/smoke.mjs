import { createClient } from 'redis';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const pkg = require('redis/package.json');

function check(ok, msg) {
  if (!ok) {
    throw new Error(`assertion failed: ${msg}`);
  }
}

async function run(host, port, resp) {
  const client = createClient({
    socket: { host, port },
    RESP: resp,
  });
  client.on('error', (err) => {
    console.error('node (node-redis): client error:', err.message);
  });
  await client.connect();
  try {
    check((await client.ping()) === 'PONG', 'PING');
    const prefix = 'chilux:smoke:node:';
    await client.del([`${prefix}k1`, `${prefix}k2`, `${prefix}counter`]);
    check((await client.set(`${prefix}k1`, 'value', { EX: 60 })) === 'OK', 'SET');
    check((await client.get(`${prefix}k1`)) === 'value', 'GET');
    const ttl = await client.ttl(`${prefix}k1`);
    check(ttl > 0 && ttl <= 60, 'TTL');
    check((await client.incr(`${prefix}counter`)) === 1, 'INCR');
    check((await client.append(`${prefix}k1`, '!')) === 6, 'APPEND');
    await client.mSet({ [`${prefix}k2`]: 'second' });
    const values = await client.mGet([`${prefix}k1`, `${prefix}k2`]);
    check(values.length === 2 && values[0] === 'value!' && values[1] === 'second', 'MGET');
    check((await client.exists([`${prefix}k1`, `${prefix}k2`])) === 2, 'EXISTS');

    const info = await client.info('server');
    check(typeof info === 'string' && info.includes('redis_version'), 'INFO');

    const found = new Set();
    // node-redis v5 yields one array of keys per SCAN page.
    for await (const keys of client.scanIterator({ MATCH: `${prefix}*`, COUNT: 100 })) {
      for (const key of keys) {
        found.add(key);
      }
    }
    check(found.has(`${prefix}k1`) && found.has(`${prefix}counter`), 'SCAN');

    const [setReply, getReply] = await Promise.all([
      client.set(`${prefix}k2`, 'pipelineset'),
      client.get(`${prefix}k2`),
    ]);
    check(setReply === 'OK' && getReply === 'pipelineset', 'pipeline');

    check((await client.del([`${prefix}k1`, `${prefix}k2`, `${prefix}counter`])) === 3, 'DEL');
    console.log(`node (node-redis ${pkg.version}, RESP${resp}): ok`);
  } finally {
    await client.quit();
  }
}

const host = process.env.CHILUX_HOST || '127.0.0.1';
const port = Number(process.env.CHILUX_PORT || '6379');
await run(host, port, 2);
await run(host, port, 3);

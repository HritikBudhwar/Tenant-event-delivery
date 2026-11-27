import pg from 'pg';
import { log } from '../log.js';

// int8 columns (event ids, sequence numbers, lease tokens) stay far below 2^53.
pg.types.setTypeParser(20, (v) => Number(v));

export function createPool(connectionString, max = 20) {
  const pool = new pg.Pool({ connectionString, max });
  pool.on('error', (err) => log.error('postgres pool error', { err: err.message }));
  return pool;
}

const RETRYABLE = new Set(['40P01' /* deadlock */, '40001' /* serialization */]);

/** Run fn inside a transaction; retries the whole transaction on deadlock. */
export async function withTx(pool, fn, retries = 3) {
  for (let attempt = 1; ; attempt++) {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      if (attempt < retries && RETRYABLE.has(err.code)) continue;
      throw err;
    } finally {
      client.release();
    }
  }
}

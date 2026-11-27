import { readFile } from 'node:fs/promises';

const SCHEMA_URL = new URL('./schema.sql', import.meta.url);
const MIGRATION_LOCK = 724_001; // arbitrary advisory-lock id

/** Applies schema.sql. The advisory lock makes concurrent starts safe. */
export async function migrate(pool) {
  const sql = await readFile(SCHEMA_URL, 'utf8');
  const client = await pool.connect();
  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK]);
    await client.query(sql);
  } finally {
    await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK]).catch(() => {});
    client.release();
  }
}

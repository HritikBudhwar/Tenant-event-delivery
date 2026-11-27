/**
 * Weighted Deficit Round Robin over tenants.
 *
 * The scarce resource is delivery slots (concurrent HTTP requests). Each time the
 * ring reaches a tenant, it earns quantum x weight credit; each slot it is given
 * costs 1. A tenant whose queue runs dry loses its leftover credit, so an idle
 * tenant cannot bank credit and burst later. A newly active tenant is served
 * within one trip round the ring, however large another tenant's backlog is.
 *
 * Pure in-memory state: each worker runs its own instance. Two workers that are
 * each fair locally give an approximately fair result overall.
 */
export class DeficitRoundRobin {
  constructor(quantum = 1) {
    this.quantum = quantum;
    this.deficit = new Map();
    this.current = null; // tenant the ring pointer is on
    this.fresh = true; // whether `current` still needs this visit's quantum
  }

  /**
   * tenants: [{ id, weight }] that currently have deliverable work.
   * Returns Map tenantId -> slots granted, in ring order. Grants are pre-charged;
   * call settle() with how many were actually used.
   */
  plan(tenants, slots) {
    const grants = new Map();
    if (tenants.length === 0 || slots <= 0) return grants;

    const weight = new Map(tenants.map((t) => [t.id, t.weight]));
    const ring = [...weight.keys()].sort();
    for (const id of this.deficit.keys()) if (!weight.has(id)) this.deficit.delete(id);
    if (!weight.has(this.current)) this.advance(ring);

    while (slots > 0) {
      const id = this.current;
      if (this.fresh) {
        this.deficit.set(id, (this.deficit.get(id) ?? 0) + this.quantum * weight.get(id));
        this.fresh = false;
      }
      const n = Math.min(Math.floor(this.deficit.get(id)), slots);
      if (n > 0) {
        grants.set(id, (grants.get(id) ?? 0) + n);
        this.deficit.set(id, this.deficit.get(id) - n);
        slots -= n;
      }
      if (this.deficit.get(id) < 1) this.advance(ring);
    }
    return grants;
  }

  /** A tenant that used fewer slots than granted has no more ready work: drop its credit. */
  settle(tenantId, granted, used) {
    if (used < granted) this.deficit.set(tenantId, 0);
  }

  advance(ring) {
    const next = this.current == null ? undefined : ring.find((id) => id > this.current);
    this.current = next ?? ring[0];
    this.fresh = true;
  }
}

// The credit check before a run is created (milestone 32.4): a workspace whose balance is 0 or less starts no run
// (`credits_exhausted`, 402). Only reads the Redis balance (`credit-store.ts`, copied from the app); the runner takes
// the node run fees. Redis out of reach or not set up lets the run start: the runner and the sweeps settle the rest.

import { Redis } from "@upstash/redis/cloudflare";
import { createCreditStore, type CreditRedis } from "./credit-store";
import type { Sql } from "./db";

export type CreditEnv = { UPSTASH_REDIS_REST_URL?: string; UPSTASH_REDIS_REST_TOKEN?: string };

/** One Redis client per isolate (REST: nothing to keep open); null when it is not set up. */
let redis: CreditRedis | null | undefined;
function creditRedis(env: CreditEnv): CreditRedis | null {
  if (redis === undefined) redis = env.UPSTASH_REDIS_REST_URL && env.UPSTASH_REDIS_REST_TOKEN ? new Redis({ url: env.UPSTASH_REDIS_REST_URL, token: env.UPSTASH_REDIS_REST_TOKEN }) : null;
  return redis;
}

/** Credits added − credits used, from Postgres: the balance Redis starts from the first time. */
async function ledgerBalance(sql: Sql, workspaceId: string): Promise<number> {
  const [row] = await sql`
    select coalesce((select sum(micro_credits) from credit_entries where workspace_id = ${workspaceId}::uuid), 0)
         - coalesce((select sum(micro_credits) from usage_events where workspace_id = ${workspaceId}::uuid), 0) as balance`;
  return Number(row?.balance ?? 0);
}

/** False when the workspace has no credits left (balance ≤ 0): the run must not be created. */
export async function hasCredits(sql: Sql, env: CreditEnv, workspaceId: string, client: CreditRedis | null = creditRedis(env)): Promise<boolean> {
  if (!client) return true;
  const result = await createCreditStore(client, { loadBalance: (id) => ledgerBalance(sql, id) }).balance(workspaceId);
  if (result.status === "unavailable") {
    console.error("[credits] Redis did not answer: the run starts without the balance check", result.error);
    return true;
  }
  return result.balance > 0;
}

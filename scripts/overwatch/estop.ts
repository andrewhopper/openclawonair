// File UUID: b2f90706-0acb-4c5b-b717-310a16579a84
/**
 * Latch, clear or read this node's Overwatch e-stop through agentd.
 *
 *   node --import ./scripts/tsx.mjs scripts/overwatch/estop.ts status
 *   node --import ./scripts/tsx.mjs scripts/overwatch/estop.ts latch "operator pulled the brake"
 *   node --import ./scripts/tsx.mjs scripts/overwatch/estop.ts clear <estopId>
 */
import { agentd } from "../../packages/ai/src/remote/agentd.ts";

async function main(): Promise<void> {
  const [op, arg] = process.argv.slice(2);
  const result =
    op === "latch"
      ? await agentd("estop", { reason: arg ?? "demo" })
      : op === "clear"
        ? await agentd("estop.clear", { estopId: arg })
        : await agentd("status", {});
  console.log(JSON.stringify(result));
}

main().catch((error) => {
  console.error(String(error));
  process.exit(1);
});

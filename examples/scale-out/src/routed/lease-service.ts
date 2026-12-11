// The lease service's container: one table in memory, seeded from the static placement. A restart
// of it would reset every epoch, so the run never restarts it; a real one keeps the table durable.
import { leaseRoutes, leaseTable } from './lease.js';
import { ownerOfSlot, podName } from './placement.js';

const replicas = Number(process.env.REPLICAS);
const slots = Number(process.env.SLOTS ?? '32');
const leases = leaseTable({ slots, ownerOf: (slot) => podName(ownerOfSlot(slot, { replicas })) });

Bun.serve({ port: 3000, fetch: leaseRoutes(leases) });
console.log(JSON.stringify({ event: 'ready', role: 'lease', slots, replicas }));

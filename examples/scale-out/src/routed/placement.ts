// The placement the lease service starts from. Ownership after that is the lease table's, and a slot
// moves by a lease transfer, not by changing `replicas`, which would move most slots at once.
import { slotForOwner, slotOf } from '@expediagroup/roke';

export interface Placement {
  readonly ordinal: number;
  readonly replicas: number;
  readonly slots: number;
}

export function ownerOfSlot(slot: number, placement: Pick<Placement, 'replicas'>): number {
  return slot % placement.replicas;
}

export function ownerOfSession(sessionId: string, placement: Pick<Placement, 'replicas' | 'slots'>): number {
  return ownerOfSlot(slotOf(sessionId, placement.slots), placement);
}

export function ownerOfUser(ownerId: string, placement: Pick<Placement, 'replicas' | 'slots'>): number {
  return ownerOfSlot(slotForOwner(ownerId, placement.slots), placement);
}

export function podName(ordinal: number): string {
  return `roke-${ordinal}`;
}

export function peerUrl(owner: string): string {
  return `http://${owner}:3000`;
}

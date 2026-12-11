// A turn is a stream; an example that wants only its result drains the stream and reads it.
import type { TurnResult, JsonObject, StreamingTurn } from '@expediagroup/roke';

export async function drain<T, TDetail extends JsonObject>(turn: StreamingTurn<T, TDetail>): Promise<TurnResult<T, TDetail>> {
  for await (const event of turn.events) {
    void event;
  }

  return turn.result;
}

import { chatProvider } from 'roke';
import type { ChatCall, ChatDetail, ChatProvider, ExecutionContext, ModelStreamEvent, StreamResult } from 'roke';

export type ChatParams = ChatCall & { readonly ctx: ExecutionContext };

/** A chat generator as a `ChatSource`, run as a provider (`chatProvider`). */
export function chatProcess(play: (params: ChatParams) => AsyncGenerator<ModelStreamEvent, StreamResult>, modelId = 'model'): ChatProvider<ChatDetail> {
  return chatProvider({
    modelId,
    streamChat(call, ctx) {
      return play({ ...call, ctx });
    },
  });
}

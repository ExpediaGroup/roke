import type { ChatProvider, CompactionContext, CompactionResult, CompactionStrategy, CompactionStrategyContext, ContentBlock, ControlWarningEvent, Message, Decision, ProducerRef, RuntimeError } from '@expediagroup/roke';
import { RokeError, decisionText, groupExchanges, unchanged } from '@expediagroup/roke';
import { keptTail } from './sliding-window.js';
import { COMPACTION_SUMMARY_METADATA_KEY, isCompactionSummary } from './summary.js';
import { truncateToolPayloads } from './argument-truncation.js';

/** Re-raises a failed model call's error as the `RokeError` it classifies back to. */
function toRokeError(error: RuntimeError): RokeError {
  return new RokeError(error.message, {
    code: error.code,
    kind: error.kind,
    retryable: error.retryable,
    details: error.details,
    clientMessage: error.clientMessage,
  });
}

/** Awaits the stream's own close, so a call that ends early leaves nothing running. */
async function closeSource<T, TReturn>(iterator: AsyncIterator<T, TReturn>): Promise<void> {
  await iterator.return?.();
}

const DEFAULT_SUMMARY_INSTRUCTION =
  'Summarize the following conversation history for continuity. State the objective, the key '
  + 'decisions made, and any open work still pending. Be concise and factual.';

const SUMMARY_SYSTEM = 'You are a summarization assistant. Produce a faithful, concise synopsis.';

const SUMMARY_ACK = 'I understand the conversation context so far.';

export interface SummarizingCompactionConfig {
  /** The chat provider that writes the synopsis: the summarizer asks it with its own system prompt and transcript. */
  model: ChatProvider;
  /**
   * Number of most-recent exchanges preserved verbatim. `compact` acts whenever there are more; to
   * act only past a size, wrap the strategy in one that returns `unchanged` below it.
   */
  keepExchanges: number;
  /** Instruction prepended to the transcript being summarized. */
  summaryInstruction?: string;
  /** Truncate oversized historical payloads before summarizing. */
  truncate?: { maxLength: number };
  /** Called when summarization fails and the strategy degrades to sliding-window drop. */
  onWarning?: (message: string) => void;
  /** Applied to the synopsis pair before it enters the spine, such as `input-framing`'s `frameMessages`. */
  frame?: (messages: readonly Message[]) => Message[];
}

const COMPACTION_PRODUCER: ProducerRef = { id: 'summarizing-compaction', kind: 'runtime', name: 'summarizing-compaction' };

// Programmer errors signal a real defect, so they propagate instead of degrading to sliding-window drop.
function isBugClassError(error: unknown): boolean {
  return (
    error instanceof TypeError
    || error instanceof RangeError
    || error instanceof ReferenceError
    || error instanceof SyntaxError
  );
}

function renderBlock(block: ContentBlock): string {
  switch (block.type) {
    case 'text':
    case 'thinking':
      return block.text;
    case 'tool_use':
      return `[tool_use ${block.name}] ${JSON.stringify(block.input)}`;
    case 'tool_result':
      return `[tool_result] ${block.content.map((c) => (c.type === 'text' ? c.text : `[${c.type}]`)).join(' ')}`;
    case 'image':
      return '[image]';
    default: {
      const _exhaustive: never = block;
      void _exhaustive;
      return '';
    }
  }
}

function renderTranscript(messages: readonly Message[]): string {
  return messages.map((m) => `${m.role}: ${m.content.map(renderBlock).join('\n')}`).join('\n\n');
}

function textOf(content: readonly ContentBlock[]): string {
  return content.filter((b) => b.type === 'text').map((b) => (b as { text: string }).text).join('');
}

export class SummarizingCompaction implements CompactionStrategy {
  private readonly model: ChatProvider;
  private readonly keepExchanges: number;
  private readonly summaryInstruction: string;
  private readonly truncate: { maxLength: number } | undefined;
  private readonly onWarning: (message: string) => void;
  private readonly frame: ((messages: readonly Message[]) => Message[]) | undefined;

  constructor(config: SummarizingCompactionConfig) {
    if (config.keepExchanges < 1) {
      throw new Error('keepExchanges must be at least 1');
    }
    this.model = config.model;
    this.keepExchanges = config.keepExchanges;
    this.summaryInstruction = config.summaryInstruction ?? DEFAULT_SUMMARY_INSTRUCTION;
    this.truncate = config.truncate;
    this.onWarning = config.onWarning ?? (() => {});
    this.frame = config.frame;
  }

  async compact(context: CompactionContext, ctx?: CompactionStrategyContext): Promise<CompactionResult> {
    const exchanges = groupExchanges(context.messages);

    if (exchanges.length <= this.keepExchanges) {
      return unchanged(context);
    }

    const { kept, older } = keptTail(exchanges, this.keepExchanges);

    // An earlier summary pair is never summarized as transcript: its synopsis is carried forward
    // into the one new pair.
    const preserved = older.filter(isCompactionSummary);
    const toSummarize = older.filter((m) => !isCompactionSummary(m));
    const slidingWindowDrop = {
      messages: [...preserved, ...kept],
    };

    if (toSummarize.length === 0) {
      return slidingWindowDrop;
    }

    let synopsis: string;
    const previousSynopsis = preserved.filter((m) => m.role === 'user').map((m) => textOf(m.content)).join('\n\n');

    try {
      synopsis = await this.summarize(toSummarize, previousSynopsis, ctx);
    }
    catch (error) {
      // An abort is the caller's deadline and a bug-class error a real defect; neither degrades.
      if (ctx?.signal?.aborted || isBugClassError(error)) {
        throw error;
      }
      const name = error instanceof Error ? error.name : 'UnknownError';
      const msg = error instanceof Error ? error.message : String(error);
      this.degrade(`summarization failed (${name}), degrading to sliding-window drop: ${msg}`, ctx);
      return slidingWindowDrop;
    }

    if (!synopsis.trim()) {
      this.degrade('summarization produced no text; degrading to sliding-window drop', ctx);
      return slidingWindowDrop;
    }

    // Rolled by drop and insert: the kernel stores the new summary as its own entry, so the old one
    // goes and the retention floor moves.
    const summaryPair = this.buildSummaryPair(synopsis);
    const messages = [...summaryPair, ...kept];
    return { messages };
  }

  // `onWarning` defaults to a no-op, so without the event a throttled summarizer would drop context
  // with no telemetry.
  private degrade(message: string, ctx?: CompactionStrategyContext): void {
    ctx?.emit({
      type: 'control.warning',
      executionId: crypto.randomUUID(),
      timestamp: Date.now(),
      producer: ctx.parentExecutionId ? { ...COMPACTION_PRODUCER, parentExecutionId: ctx.parentExecutionId } : COMPACTION_PRODUCER,
      guardName: 'summarizingCompaction',
      message,
    } satisfies ControlWarningEvent);
    this.onWarning(message);
  }

  private async summarize(toSummarize: readonly Message[], previousSynopsis: string, ctx?: CompactionStrategyContext): Promise<string> {
    const input = this.truncate
      ? truncateToolPayloads(toSummarize, { keepExchanges: 0, maxLength: this.truncate.maxLength })
      : [...toSummarize];
    const carried = previousSynopsis
      ? `${previousSynopsis}\n\nThe summary above covers what came before. Carry forward everything in it that still matters, updated by the conversation below, in one summary.\n\n`
      : '';

    const promptMessages: Message[] = [{
      role: 'user',
      content: [{ type: 'text', text: `${this.summaryInstruction}\n\n${carried}${renderTranscript(input)}` }],
    }];

    // The summarizer asks a model for a decision outside the loop: it keys on the execution id it minted, not on a kind the model labels itself.
    const execCtx = { executionId: crypto.randomUUID(), parentExecutionId: ctx?.parentExecutionId, signal: ctx?.signal };
    const stream = this.model({ system: SUMMARY_SYSTEM, messages: promptMessages, tools: [], listedTools: [] }, execCtx)[Symbol.asyncIterator]();
    let completed: Decision | undefined;
    let failure: RuntimeError | undefined;

    // Not delegated into via yield*, so nothing upstream can cascade a close into `stream`: this
    // method must close it itself.
    try {
      let result = await stream.next();

      while (!result.done) {
        ctx?.emit(result.value);

        if (result.value.executionId === execCtx.executionId && result.value.type === 'execution.completed') {
          completed = result.value.result as Decision;
        }

        if (result.value.executionId === execCtx.executionId && result.value.type === 'execution.failed') {
          failure = result.value.error;
        }

        result = await stream.next();
      }

      // An empty synopsis is indistinguishable from a model that said nothing, so a failed or
      // aborted call must reach `compact()` as a throw.
      if (failure) {
        throw toRokeError(failure);
      }

      if (!completed) {
        throw new Error('the summarizer model ended without a terminal event');
      }

      return decisionText(completed);
    }
    finally {
      await closeSource(stream);
    }
  }

  private buildSummaryPair(synopsis: string): Message[] {
    const pair: Message[] = [
      { role: 'user', content: [{ type: 'text', text: `<conversation_history_summary>\n${synopsis}\n</conversation_history_summary>` }] },
      { role: 'assistant', content: [{ type: 'text', text: SUMMARY_ACK }] },
    ];

    // The synopsis is derived from possibly injection-carrying tool results, so a consumer that
    // frames outside content frames it too.
    const framed = this.frame ? this.frame(pair) : pair;

    // Stamp the discriminant after framing so it survives whatever the frame returns.
    for (const m of framed) {
      m.metadata = { ...(m.metadata ?? {}), [COMPACTION_SUMMARY_METADATA_KEY]: true };
    }

    return framed;
  }
}

import { CoreErrors } from '@expediagroup/roke';
import type {
  BeforeActionExecutionContext,
  BeforeActionExecutionResult,
  RecordedAction,
  SessionReducer,
  SpineEntry,
  ActionInfo,
  ExecutableSpec,
  ExecutedAction,
} from '@expediagroup/roke';

// Measured as the kernel measures `ExecutedAction.resultBytes` and `inputBytes`, so what ran is measured the same way.

const utf8 = new TextEncoder();

function outputBytes(output: unknown): number {
  return typeof output === 'string' ? utf8.encode(output).byteLength : inputBytes(output);
}

function inputBytes(input: unknown): number {
  return utf8.encode(JSON.stringify(input) ?? '').byteLength;
}

export interface ExportVolume {
  readonly readBytes: Readonly<Record<string, number>>;
  readonly exportBytes: Readonly<Record<string, number>>;
  /** Sink calls, counted when they settle. */
  readonly calls: number;
}

const EMPTY_VOLUME: ExportVolume = { readBytes: {}, exportBytes: {}, calls: 0 };

export function exportVolumeOf(sessionState: Readonly<Record<string, unknown>> | undefined): ExportVolume {
  return (sessionState?.exportVolume as ExportVolume | undefined) ?? EMPTY_VOLUME;
}

function sumOf(record: Readonly<Record<string, number>>): number {
  return Object.values(record).reduce((sum, value) => sum + value, 0);
}

function added(record: Readonly<Record<string, number>>, key: string, bytes: number): Readonly<Record<string, number>> {
  return { ...record, [key]: (Object.hasOwn(record, key) ? record[key]! : 0) + bytes };
}

/**
 * Bytes read per `labels.classification` (successful results only) and sent per `labels.sinkKind`
 * (every settled attempt), kept in session state so the totals survive compaction. What was sent is
 * what ran: an `aroundActionCall` layer's input when it changed one, the proposal otherwise.
 */
export const exportVolumeReducer: SessionReducer<Record<string, unknown>, ExecutedAction> = function (state, action) {
  const volume = exportVolumeOf(state);
  const { labels, status, resultBytes, input, ran } = action;
  const classification = labels?.classification;
  const sinkKind = labels?.sinkKind;
  const read = classification !== undefined && status === 'success';
  const sent = sinkKind !== undefined;

  return {
    ...state,
    exportVolume: {
      readBytes: read ? added(volume.readBytes, classification, resultBytes) : volume.readBytes,
      exportBytes: sent ? added(volume.exportBytes, sinkKind, inputBytes(ran?.input ?? input)) : volume.exportBytes,
      calls: volume.calls + (sent ? 1 : 0),
    } satisfies ExportVolume,
  };
};

export interface Principal {
  readonly ownerId: string;
  readonly scopes: readonly string[];
}

/**
 * The principal is the session's owner, who the session was created for: `ctx.ownerId`, read from
 * the log. `scopes` are what the caller asserted, in the request's `metadata`, which the kernel
 * cannot verify. Throws without an `ownerId`, so a tool never falls back to a credential of its own.
 */
export function principalOf(ctx: { readonly ownerId?: string; readonly metadata?: Readonly<Record<string, unknown>> }): Principal {
  const { ownerId } = ctx;

  if (!ownerId) {
    throw CoreErrors.POLICY_DENIED.create('This call carries no principal: the execution context has no ownerId');
  }

  const scopes = ctx.metadata?.scopes;

  return { ownerId, scopes: Array.isArray(scopes) ? scopes.filter((scope): scope is string => typeof scope === 'string') : [] };
}

export interface VolumeLimits {
  readonly turnReadBytes?: number;
  readonly sessionReadBytes?: number;
  readonly sessionExportBytes?: number;
  readonly turnCalls?: number;
}

export interface ActionPolicyRules {
  /** Names this rule set in the audit trail. */
  readonly name: string;
  /** At or above any of these, a sink call runs and the audit carries `warning`. */
  readonly warn?: VolumeLimits;
  /** At or above any of these, a sink call waits for approval. */
  readonly approve?: VolumeLimits;
  /** At or above any of these, a sink call is refused. */
  readonly deny?: VolumeLimits;
  /** `labels.sinkKind` to the `labels.classification`s that make a call to that sink wait for approval once read this turn. */
  readonly approveSources?: Readonly<Record<string, readonly string[]>>;
  /** `labels.sinkKind` to the `labels.classification`s that make a call to that sink refused once read this turn. */
  readonly denySources?: Readonly<Record<string, readonly string[]>>;
}

interface Source {
  readonly actionId: string;
  readonly toolName: string;
  readonly classification: string;
  readonly bytes: number;
}

interface Volume {
  readonly turnReadBytes: number;
  readonly sessionReadBytes: number;
  readonly sessionExportBytes: number;
  readonly turnCalls: number;
}

const VOLUME_KEYS = ['turnReadBytes', 'sessionReadBytes', 'sessionExportBytes', 'turnCalls'] as const;

function reaches(volume: Volume, limits: VolumeLimits | undefined): boolean {
  return limits !== undefined && VOLUME_KEYS.some((key) => limits[key] !== undefined && volume[key] >= limits[key]);
}

function readsAny(sources: readonly Source[], table: ActionPolicyRules['approveSources'], sinkKind: string): boolean {
  const labels = table && Object.hasOwn(table, sinkKind) ? table[sinkKind]! : [];

  return sources.some((source) => labels.includes(source.classification));
}

/** The turn starts after its opening: the last one that is neither a steer nor a resume's words. */
export function turnEntries(spine: readonly SpineEntry[]): readonly SpineEntry[] {
  for (let i = spine.length - 1; i >= 0; --i) {
    const entry = spine[i]!;

    if (entry.kind === 'opening' && entry.steer !== true && entry.resume !== true) {
      return spine.slice(i + 1);
    }
  }

  return spine;
}

function observeSources(turn: readonly SpineEntry[], specByName: ReadonlyMap<string, ExecutableSpec>): Source[] {
  const namesById = new Map(turn.flatMap((entry) => entry.actions ?? []).map((action) => [action.id, action.name] as const));

  return turn.flatMap(function (entry) {
    if (entry.kind !== 'answer' || entry.status !== 'success') {
      return [];
    }

    const toolName = namesById.get(entry.actionId!);
    const classification = toolName === undefined ? undefined : specByName.get(toolName)?.labels?.classification;

    return classification === undefined ? [] : [{ actionId: entry.actionId!, toolName: toolName!, classification, bytes: outputBytes(entry.output) }];
  });
}

/**
 * Siblings in one decision are evaluated before any of them settles, so the session
 * totals cannot see them yet; `observeVolume` adds the ones still unanswered.
 */
function sinkCallsThrough(turn: readonly SpineEntry[], action: RecordedAction, specByName: ReadonlyMap<string, ExecutableSpec>): RecordedAction[] {
  const calls: RecordedAction[] = [];

  for (const candidate of turn.flatMap((entry) => entry.actions ?? [])) {
    if (specByName.get(candidate.name)?.labels?.sinkKind !== undefined) {
      calls.push(candidate);
    }

    if (candidate.id === action.id) {
      break;
    }
  }

  return calls;
}

function observeVolume(context: BeforeActionExecutionContext, turn: readonly SpineEntry[], sources: readonly Source[], calls: readonly RecordedAction[]): Volume {
  const session = exportVolumeOf(context.sessionState);
  const answered = new Set(turn.flatMap((entry) => (entry.actionId === undefined ? [] : [entry.actionId])));
  const pending = calls.filter((call) => !answered.has(call.id));

  return {
    turnReadBytes: sources.reduce((sum, source) => sum + source.bytes, 0),
    sessionReadBytes: sumOf(session.readBytes),
    sessionExportBytes: sumOf(session.exportBytes) + pending.reduce((sum, call) => sum + inputBytes(call.input), 0),
    turnCalls: calls.length,
  };
}

/**
 * Install as `on.beforeActionExecution`; an approve verdict pauses the turn and needs the harness
 * `approval`. The audit carries ids, labels and byte counts, never tool input or result text.
 */
export function createActionPolicy(rules: ActionPolicyRules): (context: BeforeActionExecutionContext, info: ActionInfo) => BeforeActionExecutionResult {
  return function actionPolicy(context, info) {
    const { action } = info;
    const sinkKind = info.spec?.labels?.sinkKind;

    if (sinkKind === undefined) {
      return { decision: 'allow' };
    }

    const specByName = new Map(context.executables.map((tool) => [tool.name, tool] as const));
    const turn = turnEntries(context.spine);
    const sources = observeSources(turn, specByName);
    const volume = observeVolume(context, turn, sources, sinkCallsThrough(turn, action, specByName));

    const denied = readsAny(sources, rules.denySources, sinkKind) || reaches(volume, rules.deny);
    const approval = !denied && (readsAny(sources, rules.approveSources, sinkKind) || reaches(volume, rules.approve));
    const warning = !denied && !approval && reaches(volume, rules.warn);
    const verdict = denied ? 'deny' : approval ? 'approve' : 'allow';

    const summary = { verdict, actionId: action.id, toolName: action.name, sinkKind, sources, volume };
    const audit = {
      ...summary,
      ...(warning && { warning }),
      principal: context.ownerId,
      ...(verdict !== 'allow' || warning ? { rule: rules.name } : undefined),
    };

    if (denied) {
      return { decision: 'deny', message: `the action policy "${rules.name}" does not allow it here.`, audit };
    }

    return approval
      ? { decision: 'approve', message: `Approve ${action.name}? The action policy "${rules.name}" requires it.`, audit }
      : { decision: 'allow', audit };
  };
}

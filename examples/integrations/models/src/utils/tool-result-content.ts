import type { ImageSource, ModelWarningEvent, ToolResultContent } from '@expediagroup/roke';

/**
 * Both OpenAI APIs take text-only tool results, so images are lifted into a following user
 * message and audio, which has no channel at all, degrades to a placeholder and a warning.
 */
export function normalizeToolResultContent<TLiftedPart>(
  content: ToolResultContent[],
  warnings: ModelWarningEvent[],
  providerLabel: string,
  liftImage: (source: ImageSource) => TLiftedPart,
): { text: string; liftedParts: TLiftedPart[] } {
  const textParts: string[] = [];
  const liftedParts: TLiftedPart[] = [];

  for (const c of content) {
    switch (c.type) {
      case 'text':
        textParts.push(c.text);
        break;
      case 'image':
        liftedParts.push(liftImage(c.source));
        break;
      case 'audio':
        textParts.push(`[unsupported audio type: ${c.source.media_type}]`);
        warnings.push({
          type: 'warning',
          code: 'UNSUPPORTED_AUDIO_TYPE',
          message: `Audio content in tool results is not supported by ${providerLabel}; replaced with placeholder`,
          details: { mediaType: c.source.media_type },
        });
        break;
      default: {
        const _exhaustive: never = c;
        throw new Error(`Unhandled tool result content type: ${(_exhaustive as ToolResultContent).type}`);
      }
    }
  }

  return { text: textParts.join('\n'), liftedParts };
}

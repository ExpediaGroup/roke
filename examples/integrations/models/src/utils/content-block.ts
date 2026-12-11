import type { ImageSource } from '@expediagroup/roke';

export function imageSourceToDataUri(source: ImageSource): string {
  return `data:${source.media_type};base64,${source.data}`;
}

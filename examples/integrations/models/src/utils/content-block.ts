import type { ImageSource } from 'roke';

export function imageSourceToDataUri(source: ImageSource): string {
  return `data:${source.media_type};base64,${source.data}`;
}

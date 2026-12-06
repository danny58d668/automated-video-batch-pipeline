export const API_BASE_URL = (
  import.meta.env.VITE_API_BASE_URL
  || 'https://your-api-id.execute-api.ap-southeast-2.amazonaws.com/v1/a3'
).replace(/\/+$/, '');

export const POLL_INTERVAL_MS = 5000;
export const UPLOAD_CONCURRENCY = 2;
export const MAX_BATCH_FILES = 30;
export const MAX_INPUT_BYTES = 100 * 1024 * 1024;
export const MEDIA_TYPES = {
  mp4: 'video/mp4',
  mov: 'video/quicktime',
  webm: 'video/webm',
};

export function contentType(file) {
  return MEDIA_TYPES[file.name.split('.').pop().toLowerCase()];
}

export function validateFile(file) {
  if (!file || !contentType(file)) return 'Choose an MP4, MOV or WebM video.';
  if (!file.size || file.size > MAX_INPUT_BYTES) return 'The file must be larger than 0 bytes and no larger than 100 MiB.';
  if (file.name.length > 128 || file.name !== file.name.trim()
      || /[\x00-\x1f/\\]/.test(file.name)) {
    return 'Use a filename of up to 128 characters, without path separators, control characters, or leading or trailing spaces.';
  }
  return '';
}

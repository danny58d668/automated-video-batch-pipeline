export const ACTIVE_STATUSES = ['QUEUED', 'PROCESSING'];
export const TERMINAL_STATUSES = ['SUCCEEDED', 'FAILED', 'EXPIRED'];

export const STATUS_LABELS = {
  UPLOADING: 'Awaiting upload',
  QUEUED: 'Queued',
  PROCESSING: 'Converting',
  SUCCEEDED: 'Completed',
  FAILED: 'Failed',
  EXPIRED: 'Expired',
};

export function bytes(value) {
  if (!Number.isFinite(Number(value))) return '—';
  const size = Number(value);
  if (size < 1024) return `${size} B`;
  if (size < 1024 ** 2) return `${(size / 1024).toFixed(1)} KiB`;
  return `${(size / 1024 ** 2).toFixed(2)} MiB`;
}

export function time(value) {
  if (!Number.isFinite(Number(value)) || !value) return '—';
  return new Date(Number(value) * 1000).toLocaleString('en-AU', { hour12: false });
}

export function seconds(value) {
  return Number.isFinite(Number(value)) ? `${Number(value).toFixed(1)} s` : '—';
}

export function sizeChange(input, output) {
  if (!(input > 0) || !(output > 0)) return '—';
  const change = (1 - output / input) * 100;
  return `${change >= 0 ? 'Smaller by' : 'Larger by'} ${Math.abs(change).toFixed(1)}%`;
}

export function errorText(error, signingIn = false) {
  if (error.status === 401) return signingIn ? 'Incorrect username or password. Please try again.' : 'Your session has expired. Please sign in again.';
  const messages = {
    CONFIRMATION_REQUIRED: 'Confirm your email address before signing in.',
    PASSWORD_RESET_REQUIRED: 'Reset your password before signing in.',
    ADDITIONAL_AUTH_REQUIRED: 'Complete the required password change or multi-factor verification before using this sign-in page.',
    AUTH_RATE_LIMITED: 'Too many sign-in attempts. Please try again later.',
    AUTH_UNAVAILABLE: 'Sign-in is temporarily unavailable. Please try again later.',
    ORIGIN_NOT_ALLOWED: 'This website address is not authorised to access the service.',
    NOT_FOUND: 'Job not found. Check the job ID and sign in with the account that created it.',
    HTTP_404: 'The requested endpoint was not found. Check the service address and route.',
    ROUTE_NOT_FOUND: 'The service route does not match. Please contact the administrator.',
    SERVICE_UNAVAILABLE: 'The service is temporarily unavailable. Please try again later.',
    INTERNAL_ERROR: 'The service could not complete the request. Please try again later.',
    TASK_EXPIRED: 'This job has expired. Please create a new job.',
    UPLOAD_EXPIRED: 'Upload authorisation has expired. Retry to get a new form, or create a new job if the job has also expired.',
    RESULT_EXPIRED: 'This result has expired. Please create a new conversion job.',
    RESULT_NOT_READY: 'The result is not ready yet. Please check again shortly.',
    INPUT_NOT_READY: 'The uploaded file is not available yet. Please retry submission.',
  };
  return messages[error.code] || error.message || 'The request failed. Please try again.';
}

export function mergeJob(current, next) {
  if (!current || current.jobId !== next.jobId) return next;
  if (Number(next.updatedAt) < Number(current.updatedAt)) return current;
  if (current.status === 'EXPIRED' && next.status !== 'EXPIRED') return current;
  if (TERMINAL_STATUSES.includes(current.status) && !TERMINAL_STATUSES.includes(next.status)) return current;
  if (ACTIVE_STATUSES.includes(current.status) && next.status === 'UPLOADING') return current;
  return next;
}

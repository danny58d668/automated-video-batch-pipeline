import { API_BASE_URL, contentType } from './config';

export class ApiError extends Error {
  constructor(status, code, message, requestId = '') {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.requestId = requestId;
  }
}

async function request(path, { method = 'GET', token, body, headers = {}, signal } = {}) {
  const controller = new AbortController();
  const abort = () => controller.abort();
  if (signal?.aborted) controller.abort();
  signal?.addEventListener('abort', abort, { once: true });
  const timeout = setTimeout(abort, 35000);
  try {
    const response = await fetch(`${API_BASE_URL}${path}`, {
      method,
      signal: controller.signal,
      credentials: 'omit',
      cache: 'no-store',
      headers: {
        Accept: 'application/json',
        ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
        ...headers,
      },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    const text = await response.text();
    let payload;
    try {
      payload = text ? JSON.parse(text) : {};
    } catch {
      throw new ApiError(response.status, 'INVALID_RESPONSE', 'The service returned an unreadable response. Please try again later.');
    }
    if (!response.ok) {
      throw new ApiError(response.status, payload.error?.code || `HTTP_${response.status}`,
        payload.error?.message || payload.message || 'The request failed. Please try again.', payload.requestId);
    }
    return payload;
  } catch (error) {
    if (signal?.aborted) throw new DOMException('Request cancelled', 'AbortError');
    if (error instanceof ApiError) throw error;
    if (controller.signal.aborted) {
      throw new ApiError(408, 'REQUEST_TIMEOUT', 'The request timed out. Your job may have been accepted. Look it up by ID or try again.');
    }
    throw new ApiError(0, 'NETWORK_ERROR', 'The request could not complete. Check your connection and try again.');
  } finally {
    clearTimeout(timeout);
    signal?.removeEventListener('abort', abort);
  }
}

export async function login(username, password, signal) {
  const result = await request('/auth/login', {
    method: 'POST', body: { username, password }, signal,
  });
  if (typeof result.accessToken !== 'string' || !result.accessToken
      || !Number.isFinite(result.expiresIn) || result.expiresIn <= 0) {
    throw new ApiError(502, 'INVALID_RESPONSE', 'The sign-in service did not return valid credentials. Check its configuration.');
  }
  return result;
}

export function createJob(token, file, key, signal) {
  return request('/jobs', {
    method: 'POST', token, signal,
    headers: { 'Idempotency-Key': key },
    body: { filename: file.name, sizeBytes: file.size, contentType: contentType(file) },
  });
}

export function submitJob(token, jobId, signal) {
  return request(`/jobs/${encodeURIComponent(jobId)}/submit`, {
    method: 'POST', token, body: {}, signal,
  });
}

export function getJob(token, jobId, signal) {
  return request(`/jobs/${encodeURIComponent(jobId)}`, { token, signal });
}

export function getResult(token, jobId, signal) {
  return request(`/jobs/${encodeURIComponent(jobId)}/result`, { token, signal });
}

function uploadError(xhr) {
  const xml = new DOMParser().parseFromString(xhr.responseText, 'application/xml');
  const code = xml.querySelector('Error > Code')?.textContent || 'UPLOAD_FAILED';
  const message = xml.querySelector('Error > Message')?.textContent || '';
  const expired = code === 'ExpiredToken' || /expired/i.test(message);
  return new ApiError(xhr.status, expired ? 'UPLOAD_EXPIRED' : code,
    expired ? 'Upload authorisation has expired. Try again to get a new upload form.' : 'The video upload failed. Please try again.');
}

export function uploadFile(upload, file, onProgress, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new DOMException('Upload cancelled', 'AbortError'));
      return;
    }
    if (!upload || upload.method !== 'POST' || !upload.url || !upload.fields
        || !Number.isFinite(upload.expiresAt) || upload.expiresAt * 1000 <= Date.now()) {
      reject(new ApiError(400, 'UPLOAD_EXPIRED', 'The upload form is unavailable or expired. Try again to get a new form.'));
      return;
    }
    const form = new FormData();
    // Keep every field from this response together; append the file last.
    Object.entries(upload.fields).forEach(([name, value]) => form.append(name, value));
    form.append(upload.fileField || 'file', file, file.name);
    const xhr = new XMLHttpRequest();
    const abort = () => xhr.abort();
    const cleanup = () => signal?.removeEventListener('abort', abort);
    xhr.upload.onprogress = (event) => {
      if (event.lengthComputable) onProgress(Math.min(100, Math.round(event.loaded / event.total * 100)));
    };
    xhr.onload = () => {
      cleanup();
      if (xhr.status >= 200 && xhr.status < 300) {
        onProgress(100);
        resolve();
      } else reject(uploadError(xhr));
    };
    xhr.onerror = () => {
      cleanup();
      reject(new ApiError(0, 'UPLOAD_NETWORK_ERROR', 'The upload connection was interrupted. Check your connection and try again.'));
    };
    xhr.ontimeout = () => {
      cleanup();
      reject(new ApiError(408, 'UPLOAD_TIMEOUT', 'The file upload timed out. Please try again.'));
    };
    xhr.onabort = () => {
      cleanup();
      reject(new DOMException('Upload cancelled', 'AbortError'));
    };
    xhr.open('POST', upload.url);
    xhr.timeout = 600000;
    xhr.withCredentials = false;
    signal?.addEventListener('abort', abort, { once: true });
    // The browser supplies multipart Content-Type/boundary. S3 needs no JWT.
    xhr.send(form);
  });
}

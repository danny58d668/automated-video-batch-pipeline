import { useCallback, useEffect, useRef, useState } from 'react';
import { createJob, getJob, getResult, submitJob, uploadFile } from './api';
import { MAX_BATCH_FILES, POLL_INTERVAL_MS, UPLOAD_CONCURRENCY, validateFile } from './config';
import { ACTIVE_STATUSES, errorText, mergeJob } from './format';

// Start at most `limit` requests together, without abandoning other rows on one failure.
async function pool(items, limit, signal, action) {
  let cursor = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (!signal.aborted && cursor < items.length) {
      const item = items[cursor++];
      await action(item);
    }
  }));
}

function entry(file = null, job = null) {
  return {
    id: crypto.randomUUID(), file, job, uploaded: false, progress: 0,
    phase: null, error: null, pollNotice: '', pollPaused: false,
    pollFailures: 0, nextPollAt: 0, download: null, linkStale: false,
  };
}

function publicJob(next) {
  // A form belongs to one upload attempt; do not retain signed fields in the job list.
  const { upload, ...job } = next;
  return job;
}

export default function useBatchJobs() {
  const [session, setSession] = useState(null);
  const [rows, setRows] = useState([]);
  const [operation, setOperation] = useState(null);
  const [error, setError] = useState(null);
  const [notice, setNotice] = useState('');
  const [recoveryIds, setRecoveryIds] = useState([]);
  const sessionRef = useRef(null);
  const rowsRef = useRef([]);
  const operationRef = useRef(null);
  const controllers = useRef(new Set());

  function commit(change) {
    const next = change(rowsRef.current);
    rowsRef.current = next;
    setRows(next);
  }

  function update(id, change) {
    commit((current) => current.map((row) => row.id === id ? change(row) : row));
  }

  function applyJob(id, next) {
    update(id, (row) => {
      const job = mergeJob(row.job, publicJob(next));
      const uploaded = row.uploaded || ['QUEUED', 'PROCESSING', 'SUCCEEDED', 'FAILED'].includes(job.status);
      return { ...row, job, uploaded,
        progress: uploaded ? 100 : row.progress, error: null,
        pollNotice: '', pollPaused: false, pollFailures: 0, nextPollAt: 0 };
    });
  }

  const endSession = useCallback((message = '') => {
    const ids = message ? rowsRef.current.flatMap((row) => row.job ? [row.job.jobId] : []) : [];
    sessionRef.current = null;
    for (const controller of controllers.current) controller.abort();
    controllers.current.clear();
    operationRef.current = null;
    rowsRef.current = [];
    setRows([]);
    setSession(null);
    setOperation(null);
    setError(null);
    setNotice(message);
    setRecoveryIds(ids);
  }, []);

  useEffect(() => () => {
    sessionRef.current = null;
    operationRef.current = null;
    for (const controller of controllers.current) controller.abort();
  }, []);

  useEffect(() => {
    if (!session) return undefined;
    const timer = setTimeout(() => endSession('Your session has expired. Submitted jobs keep running. Sign in again and find them by ID.'),
      Math.max(0, session.expiresAt - Date.now()));
    return () => clearTimeout(timer);
  }, [session, endSession]);

  function signedIn(username, auth) {
    const next = { username, token: auth.accessToken,
      expiresAt: Date.now() + Math.max(0, auth.expiresIn * 1000 - 10000) };
    sessionRef.current = next;
    setSession(next);
    setNotice('');
    setError(null);
  }

  function alive(active) {
    return !active.controller.signal.aborted && sessionRef.current === active.session;
  }

  function failure(reason, active, id) {
    if (!alive(active) || reason.name === 'AbortError') return;
    if (reason.status === 401) {
      endSession('Your session is no longer valid. Submitted jobs keep running. Sign in again and find them by ID.');
      return;
    }
    const next = { message: errorText(reason), requestId: reason.requestId, code: reason.code };
    if (id) update(id, (row) => ({ ...row, error: next }));
    else setError(next);
  }

  function begin(name) {
    if (operationRef.current || !sessionRef.current) return null;
    const active = { controller: new AbortController(), session: sessionRef.current };
    operationRef.current = active;
    controllers.current.add(active.controller);
    setOperation(name);
    setError(null);
    setNotice('');
    return active;
  }

  function finish(active) {
    controllers.current.delete(active.controller);
    if (operationRef.current !== active) return;
    operationRef.current = null;
    setOperation(null);
  }

  function addFiles(candidates) {
    if (!sessionRef.current || operationRef.current) return [];
    const added = [];
    const problems = [];
    for (const file of candidates) {
      const problem = validateFile(file);
      if (problem) { problems.push(`${file.name}: ${problem}`); continue; }
      if (rowsRef.current.length + added.length >= MAX_BATCH_FILES) {
        problems.push(`Only ${MAX_BATCH_FILES} files can be tracked at once. ${file.name} was not added.`);
        continue;
      }
      // Re-selecting a file intentionally creates a separate job and idempotency key.
      added.push(entry(file));
    }
    if (added.length) commit((current) => [...current, ...added]);
    setError(problems.length ? { message: problems.slice(0, 3).join(' ')
      + (problems.length > 3 ? ` ${problems.length - 3} more files were not added.` : '') } : null);
    setNotice('');
    return added.map((row) => row.id);
  }

  function removeRow(id) {
    if (operationRef.current) return;
    commit((current) => current.filter((row) => row.id !== id));
  }

  async function uploadOne(id, active) {
    const row = rowsRef.current.find((item) => item.id === id);
    if (!row?.file || row.uploaded || (row.job && row.job.status !== 'UPLOADING')) return;
    update(id, (current) => ({ ...current, phase: 'creating', error: null }));
    try {
      const created = await createJob(active.session.token, row.file, row.id, active.controller.signal);
      if (!alive(active)) return;
      applyJob(id, created);
      if (created.status !== 'UPLOADING') return;
      update(id, (current) => ({ ...current, phase: 'uploading', progress: 0 }));
      await uploadFile(created.upload, row.file, (progress) => {
        if (alive(active)) update(id, (current) => ({ ...current, progress }));
      }, active.controller.signal);
      if (alive(active)) update(id, (current) => ({ ...current, uploaded: true, progress: 100 }));
    } catch (reason) {
      if (alive(active) && reason.status === 410) {
        update(id, (current) => current.job
          ? { ...current, job: { ...current.job, status: 'EXPIRED' } } : current);
      }
      failure(reason, active, id);
    } finally {
      if (alive(active)) update(id, (current) => ({ ...current, phase: null }));
    }
  }

  async function submitOne(id, active) {
    const row = rowsRef.current.find((item) => item.id === id);
    if (!row?.job || row.job.status !== 'UPLOADING') return;
    update(id, (current) => ({ ...current, phase: 'submitting', error: null }));
    try {
      const next = await submitJob(active.session.token, row.job.jobId, active.controller.signal);
      if (alive(active)) applyJob(id, next);
    } catch (reason) {
      if (alive(active) && reason.status === 410) {
        update(id, (current) => ({ ...current, job: { ...current.job, status: 'EXPIRED' } }));
      }
      failure(reason, active, id);
    } finally {
      if (alive(active)) update(id, (current) => ({ ...current, phase: null }));
    }
  }

  async function uploadBatch(submitAfterUpload, onlyIds = null) {
    const scope = onlyIds || rowsRef.current.map((row) => row.id);
    const ids = rowsRef.current.filter((row) => scope.includes(row.id) && row.file && !row.uploaded
      && (!row.job || row.job.status === 'UPLOADING')).map((row) => row.id);
    if (!ids.length) return;
    const active = begin('uploading');
    if (!active) return;
    try {
      await pool(ids, UPLOAD_CONCURRENCY, active.controller.signal, (id) => uploadOne(id, active));
      if (!alive(active)) return;
      // Uploads settle before any automatic submission from this batch starts.
      const ready = rowsRef.current.filter((row) => scope.includes(row.id)
        && row.uploaded && row.job?.status === 'UPLOADING').map((row) => row.id);
      if (submitAfterUpload && ready.length) {
        setOperation('submitting');
        await pool(ready, UPLOAD_CONCURRENCY, active.controller.signal, (id) => submitOne(id, active));
      }
      if (alive(active)) setNotice(submitAfterUpload
        ? 'Batch upload and submission requests finished. Check each row for its status or retry action.'
        : 'Uploads finished. Select Submit uploaded jobs to queue the files that are ready.');
    } finally {
      finish(active);
    }
  }

  async function submitReady() {
    const ids = rowsRef.current.filter((row) => row.uploaded && row.job?.status === 'UPLOADING').map((row) => row.id);
    if (!ids.length) return;
    const active = begin('submitting');
    if (!active) return;
    try {
      await pool(ids, UPLOAD_CONCURRENCY, active.controller.signal, (id) => submitOne(id, active));
      if (alive(active)) setNotice('Submission requests finished. Queued and converting jobs update automatically.');
    } finally { finish(active); }
  }

  async function checkUpload(id) {
    const active = begin('submitting');
    if (!active) return;
    try { await submitOne(id, active); } finally { finish(active); }
  }

  async function findTask(jobId) {
    const id = jobId.trim();
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(id)) {
      setError({ message: 'Enter a valid job ID.' });
      return null;
    }
    const existing = rowsRef.current.find((row) => row.job?.jobId === id);
    if (!existing && rowsRef.current.length >= MAX_BATCH_FILES) {
      setError({ message: `Remove a row before tracking more than ${MAX_BATCH_FILES} jobs.` });
      return null;
    }
    const active = begin('querying');
    if (!active) return null;
    try {
      const next = await getJob(active.session.token, id, active.controller.signal);
      if (!alive(active)) return null;
      if (existing) { applyJob(existing.id, next); return existing.id; }
      const added = entry(null, publicJob(next));
      added.uploaded = ['QUEUED', 'PROCESSING', 'SUCCEEDED', 'FAILED'].includes(next.status);
      added.progress = added.uploaded ? 100 : 0;
      commit((current) => [...current, added]);
      return added.id;
    } catch (reason) {
      failure(reason, active, existing?.id);
      return null;
    } finally { finish(active); }
  }

  async function loadResult(id) {
    const row = rowsRef.current.find((item) => item.id === id);
    if (row?.job?.status !== 'SUCCEEDED') return;
    const active = begin('result');
    if (!active) return;
    update(id, (current) => ({ ...current, phase: 'result' }));
    try {
      const result = await getResult(active.session.token, row.job.jobId, active.controller.signal);
      if (!alive(active)) return;
      if (new URL(result.url).protocol !== 'https:') throw new Error('The result address is invalid. Please try again later.');
      update(id, (current) => ({ ...current, download: result, linkStale: false, error: null }));
    } catch (reason) {
      if (alive(active) && reason.status === 410) {
        update(id, (current) => ({ ...current, job: { ...current.job, status: 'EXPIRED' }, download: null }));
      }
      failure(reason, active, id);
    } finally {
      if (alive(active)) update(id, (current) => ({ ...current, phase: null }));
      finish(active);
    }
  }

  useEffect(() => {
    if (!session) return undefined;
    const controller = new AbortController();
    controllers.current.add(controller);
    const active = { controller, session };
    let timer;
    async function poll() {
      const ids = rowsRef.current.filter((row) => ACTIVE_STATUSES.includes(row.job?.status)
        && !row.pollPaused && row.nextPollAt <= Date.now()).map((row) => row.id);
      await pool(ids, UPLOAD_CONCURRENCY, controller.signal, async (id) => {
        const row = rowsRef.current.find((item) => item.id === id);
        if (!row) return;
        try {
          const next = await getJob(session.token, row.job.jobId, controller.signal);
          if (alive(active)) applyJob(id, next);
        } catch (reason) {
          if (!alive(active)) return;
          if (reason.status === 401) { failure(reason, active); return; }
          update(id, (current) => {
            const failures = current.pollFailures + 1;
            const paused = reason.status === 403 || reason.status === 404;
            return { ...current, pollFailures: failures, pollPaused: paused,
              nextPollAt: Date.now() + Math.min(30000, POLL_INTERVAL_MS * 2 ** Math.min(failures, 3)),
              pollNotice: paused ? errorText(reason)
                : 'Status updates are temporarily unavailable. Retrying automatically.' };
          });
        }
      });
      if (alive(active)) timer = setTimeout(poll, POLL_INTERVAL_MS);
    }
    timer = setTimeout(poll, POLL_INTERVAL_MS);
    return () => { clearTimeout(timer); controller.abort(); controllers.current.delete(controller); };
  }, [session]);

  // The API decides upload expiry, including submissions accepted just before a deadline.
  // One timer handles retained results and signed-link expiries across the list.
  useEffect(() => {
    const expiries = rows.flatMap((row) => [
      row.job?.status === 'SUCCEEDED' ? row.job.resultExpiresAt * 1000 : Infinity,
      row.download ? Math.min(row.download.urlExpiresAt || Infinity,
        row.download.resultExpiresAt || Infinity) * 1000 - 5000 : Infinity,
    ]).filter(Number.isFinite);
    if (!expiries.length) return undefined;
    const timer = setTimeout(() => {
      const timestamp = Date.now();
      commit((current) => current.map((row) => {
        const deadline = row.job?.status === 'SUCCEEDED' ? row.job.resultExpiresAt : null;
        if (deadline && deadline * 1000 <= timestamp) {
          return { ...row, job: { ...row.job, status: 'EXPIRED' }, download: null };
        }
        if (row.download && Math.min(row.download.urlExpiresAt || Infinity,
          row.download.resultExpiresAt || Infinity) * 1000 - 5000 <= timestamp) {
          return { ...row, download: null, linkStale: true };
        }
        return row;
      }));
    }, Math.max(0, Math.min(...expiries) - Date.now()));
    return () => clearTimeout(timer);
  }, [rows]);

  return { session, rows, operation, error, notice, recoveryIds, setError,
    signedIn, endSession, addFiles, removeRow, uploadBatch, submitReady,
    checkUpload, findTask, loadResult };
}

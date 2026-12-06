import React, { useEffect, useRef, useState } from 'react';
import { login } from './api';
import { MAX_BATCH_FILES, UPLOAD_CONCURRENCY } from './config';
import useBatchJobs from './useBatchJobs';
import {
  ACTIVE_STATUSES, STATUS_LABELS,
  bytes, errorText, seconds, sizeChange, time,
} from './format';


function FilmIcon({ className = '' }) {
  return (
    <svg className={className} viewBox="0 0 32 32" fill="none" aria-hidden="true">
      <rect x="4" y="5" width="24" height="22" rx="5" stroke="currentColor" strokeWidth="2" />
      <path d="M10 5v22M22 5v22M4 12h6M4 20h6M22 12h6M22 20h6" stroke="currentColor" strokeWidth="2" />
      <path d="m14 12 6 4-6 4v-8Z" fill="currentColor" />
    </svg>
  );
}

function ErrorNotice({ error }) {
  if (!error) return null;
  return (
    <div className="notice notice-error" role="alert">
      <p>{error.message}</p>
      {error.requestId && <small>Request ID: {error.requestId}</small>}
    </div>
  );
}

function LoginForm({ onLogin }) {
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState(null);
  const controller = useRef(null);

  useEffect(() => () => controller.current?.abort(), []);

  async function signIn(event) {
    event.preventDefault();
    if (controller.current) return;
    const active = new AbortController();
    controller.current = active;
    setBusy(true);
    setError(null);
    try {
      const auth = await login(username.trim(), password, active.signal);
      if (!active.signal.aborted) onLogin(username.trim(), auth);
    } catch (failure) {
      if (!active.signal.aborted) {
        setError({ message: errorText(failure, true), requestId: failure.requestId });
      }
    } finally {
      if (!active.signal.aborted) {
        controller.current = null;
        setPassword('');
        setBusy(false);
      }
    }
  }

  return (
    <form className="login-form" onSubmit={signIn}>
      <div>
        <h2>Sign in to start converting</h2>
        <p className="muted">Use your registered and confirmed account.</p>
      </div>
      <ErrorNotice error={error} />
      <label htmlFor="username">Username or email</label>
      <input id="username" autoComplete="username" required maxLength={128}
        value={username} onChange={(event) => setUsername(event.target.value)} disabled={busy} />
      <label htmlFor="password">Password</label>
      <input id="password" type="password" autoComplete="current-password" required maxLength={256}
        value={password} onChange={(event) => setPassword(event.target.value)} disabled={busy} />
      <button className="button button-primary" type="submit" disabled={busy}>
        {busy ? 'Signing in…' : 'Sign in and start'}
      </button>
      <p className="fine-print">If your session expires, sign in again to check your submitted jobs.</p>
    </form>
  );
}

function TaskTimeline({ job, operation, uploadPercent, uploaded }) {
  let position = { UPLOADING: 0, QUEUED: 1, PROCESSING: 2, SUCCEEDED: 3, FAILED: 2 }[job.status] ?? -1;
  if (uploaded && job.status === 'UPLOADING') position = 1;
  const labels = ['Upload', 'Queue', 'Convert', 'Ready'];
  return (
    <ol className="timeline" aria-label="Job processing stages">
      {labels.map((label, index) => {
        const done = position > index || (job.status === 'SUCCEEDED' && index === 3);
        const current = position === index && job.status !== 'SUCCEEDED';
        return (
          <li key={label} className={`${done ? 'step-done' : ''} ${current ? 'step-current' : ''}`}>
            <span className="step-number" aria-hidden="true">{done ? '✓' : index + 1}</span>
            <span>{label}</span>
            {current && operation === 'uploading' && <small>{uploadPercent}%</small>}
          </li>
        );
      })}
    </ol>
  );
}

function rowLabel(row) {
  if (row.phase === 'creating') return 'Creating job';
  if (row.phase === 'uploading') return row.progress === 100 ? 'Confirming upload' : 'Uploading';
  if (row.phase === 'submitting') return 'Submitting';
  if (row.job?.status === 'UPLOADING' && row.uploaded) return 'Ready to submit';
  if (row.error && (!row.job || row.job.status === 'UPLOADING')) return 'Needs attention';
  return STATUS_LABELS[row.job?.status] || 'Selected';
}

function exportJobList(rows) {
  const headers = ['job_id', 'filename', 'status', 'upload_percent', 'upload_confirmed', 'attempts', 'created_utc',
    'queued_utc', 'last_started_utc', 'finished_utc', 'input_bytes', 'output_bytes',
    'conversion_seconds', 'error_code'];
  const iso = (value) => value ? new Date(value * 1000).toISOString() : '';
  const cell = (value) => {
    let text = String(value ?? '');
    if (/^[=+\-@\t\r]/.test(text)) text = "'" + text;
    return '"' + text.replace(/"/g, '""') + '"';
  };
  const lines = rows.map((row) => {
    const job = row.job || {};
    return [job.jobId, row.file?.name || job.originalFilename, job.status || 'SELECTED',
      row.progress, row.uploaded, job.attempts, iso(job.createdAt), iso(job.queuedAt), iso(job.startedAt),
      iso(job.finishedAt), job.inputBytes || row.file?.size, job.outputBytes,
      job.result?.elapsed_seconds, job.error?.code || row.error?.code].map(cell).join(',');
  });
  const url = URL.createObjectURL(new Blob(['\uFEFF', [headers.join(','), ...lines].join('\r\n')], { type: 'text/csv;charset=utf-8' }));
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = 'video-jobs-' + new Date().toISOString().replace(/[:.]/g, '-') + '.csv';
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export default function App() {
  const batch = useBatchJobs();
  const { session, rows, operation } = batch;
  const [selectedId, setSelectedId] = useState(null);
  const [lookupId, setLookupId] = useState('');
  const [submitTogether, setSubmitTogether] = useState(true);
  const [dragging, setDragging] = useState(false);
  const selected = rows.find((row) => row.id === selectedId) || rows[0] || null;
  const job = selected?.job;
  const download = selected?.download;
  const busy = Boolean(operation);
  const canChoose = Boolean(session) && !busy && rows.length < MAX_BATCH_FILES;
  const pending = rows.filter((row) => row.file && !row.uploaded && (!row.job || row.job.status === 'UPLOADING'));
  const ready = rows.filter((row) => row.uploaded && row.job?.status === 'UPLOADING');
  const count = (status) => rows.filter((row) => row.job?.status === status).length;
  const totalBytes = rows.reduce((total, row) => total + (row.file?.size || row.job?.inputBytes || 0), 0);

  function chooseFiles(files) {
    const added = batch.addFiles(Array.from(files));
    if (added.length) setSelectedId(added[0]);
  }

  async function findTask(event) {
    event.preventDefault();
    const id = await batch.findTask(lookupId);
    if (id) setSelectedId(id);
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <a className="brand" href="./" aria-label="Cloud Video Converter home">
          <span className="brand-mark"><FilmIcon /></span>
          <span>Cloud Video <strong>Converter</strong></span>
        </a>
        <div className="account">
          {session ? <>
            <span className="account-name"><span className="online-dot" />{session.username}</span>
            <button className="button button-text" onClick={() => batch.endSession()}>Sign out</button>
          </> : <span className="topbar-note">Short video conversion</span>}
        </div>
      </header>

      <main>
        <section className="hero">
          <p className="eyebrow">UPLOAD. CONVERT. SHARE.</p>
          <h1>Convert your videos to <span>MP4.</span></h1>
          <p className="hero-description">Upload a batch of short videos. Convert each to H.264 MP4 with its original aspect ratio and AAC audio when present.</p>
          <div className="format-tags"><span>MP4 · MOV · WebM</span><span>100 MiB per file</span><span>120 seconds per video</span><span>Up to {MAX_BATCH_FILES} files</span></div>
        </section>

        {batch.notice && <div className="notice notice-info" role="status"><p>{batch.notice}</p></div>}
        {batch.recoveryIds.length > 0 && <details className="recovery-ids">
          <summary>Keep these job IDs to resume after signing in</summary>
          <pre>{batch.recoveryIds.join('\n')}</pre>
        </details>}
        <ErrorNotice error={batch.error} />

        <div className="workspace">
          <section className="card upload-card" aria-labelledby="upload-title">
            <div className="card-heading"><span className="section-number">01</span><h2 id="upload-title">Start a batch</h2><span className="subtle-tag">H.264 MP4</span></div>
            {!session ? <LoginForm onLogin={batch.signedIn} /> : <>
              <label htmlFor="video-files" className={'dropzone' + (dragging ? ' dropzone-active' : '') + (!canChoose ? ' dropzone-disabled' : '')}
                onDragOver={(event) => { event.preventDefault(); if (canChoose) setDragging(true); }}
                onDragLeave={() => setDragging(false)}
                onDrop={(event) => {
                  event.preventDefault(); setDragging(false);
                  if (canChoose) chooseFiles(event.dataTransfer.files);
                }}>
                <input id="video-files" className="visually-hidden" type="file" accept=".mp4,.mov,.webm" multiple
                  disabled={!canChoose} onChange={(event) => {
                    chooseFiles(event.target.files);
                    event.target.value = '';
                  }} />
                <span className="upload-icon"><FilmIcon /></span>
                <strong>{rows.length ? rows.length + (rows.length === 1 ? ' video in your list' : ' videos in your list') : 'Drop videos here, or click to browse'}</strong>
                <span>{rows.length ? bytes(totalBytes) + ' total · ' + pending.length + ' waiting to upload' : 'Select multiple MP4, MOV or WebM files'}</span>
                <span className="choose-file">{rows.length >= MAX_BATCH_FILES ? 'File limit reached' : rows.length ? 'Add more videos' : 'Choose videos'} <span aria-hidden="true">↗</span></span>
              </label>
              <div className="profile-row"><span>Output format</span><strong>MP4 · H.264 / AAC</strong></div>
              <div className="profile-row"><span>Frame sizing</span><strong>Keep aspect ratio · No upscaling</strong></div>
              <div className="profile-row"><span>Concurrent uploads</span><strong>Up to {UPLOAD_CONCURRENCY} files</strong></div>
              <p className="fine-print upload-limits">Each input: up to 100 MiB, 120 seconds and 1920 px on the longest side. Output: up to 1280 px on the longest side and 720 px on the shortest. Videos without audio stay silent. Use footage approved for public demonstrations.</p>
              <label className="batch-option" htmlFor="submit-together">
                <input id="submit-together" type="checkbox" checked={submitTogether} disabled={busy}
                  onChange={(event) => setSubmitTogether(event.target.checked)} />
                <span>Submit together when uploads finish</span>
              </label>
              <p className="fine-print">All uploads in this batch finish before successful uploads are submitted. Uncheck to upload first and submit them together later.</p>
              <button className="button button-primary convert-button" disabled={!pending.length || busy}
                onClick={() => batch.uploadBatch(submitTogether)}>
                {operation === 'uploading' ? 'Uploading batch…' : operation === 'submitting' ? 'Submitting jobs…'
                  : submitTogether ? 'Upload and submit batch (' + pending.length + ')' : 'Upload batch (' + pending.length + ')'}
                <span aria-hidden="true">→</span>
              </button>
              <button className="button button-secondary batch-submit" disabled={!ready.length || busy} onClick={batch.submitReady}>
                Submit uploaded jobs ({ready.length})
              </button>
              <p className="fine-print batch-footnote">Successful uploads can be submitted even if another file fails. Upload windows expire; submit promptly after the batch is ready.</p>
            </>}
          </section>

          <section className="card task-card" aria-labelledby="task-title">
            <div className="card-heading"><span className="section-number">02</span><h2 id="task-title">Your jobs</h2><span className="subtle-tag">{rows.length} / {MAX_BATCH_FILES}</span></div>
            <form className="lookup-form" onSubmit={findTask}>
              <label htmlFor="lookup-id">Find an existing job and add it to this list.</label>
              <div className="lookup-controls">
                <input id="lookup-id" value={lookupId} onChange={(event) => setLookupId(event.target.value)}
                  maxLength={128} placeholder="Job ID" disabled={!session || busy} autoComplete="off" />
                <button className="button button-secondary" type="submit" disabled={!session || busy || !lookupId.trim()}>
                  {operation === 'querying' ? 'Checking…' : 'Find job'}
                </button>
              </div>
            </form>
            {!rows.length ? <div className="task-empty">
              <span className="empty-icon"><FilmIcon /></span>
              <h3>Your next batch starts here</h3>
              <p>Select videos to follow each upload, queue and conversion status in this list.</p>
            </div> : <>
              <div className="batch-summary" aria-label="Batch job counts">
                <div><strong>{ready.length}</strong><span>Ready to submit</span></div>
                <div><strong>{count('QUEUED')}</strong><span>Queued</span></div>
                <div><strong>{count('PROCESSING')}</strong><span>Converting</span></div>
                <div><strong>{count('SUCCEEDED')}</strong><span>Completed</span></div>
              </div>
              <ul className="job-list" aria-label="Videos and job status">
                {rows.map((row) => <li key={row.id} className={'job-row' + (row.id === selected?.id ? ' job-selected' : '') + (row.error ? ' job-attention' : '')}>
                  <button className="job-select" onClick={() => setSelectedId(row.id)} aria-pressed={row.id === selected?.id}>
                    <span className="job-row-heading">
                      <strong>{row.file?.name || row.job?.originalFilename}</strong>
                      <span className={'status-badge status-' + (row.job?.status || 'uploading').toLowerCase()}>{rowLabel(row)}</span>
                    </span>
                    <span className="job-row-meta">{bytes(row.file?.size || row.job?.inputBytes)}{row.job ? ' · ' + row.job.jobId : ' · Job not created yet'}</span>
                    {(!row.job || row.job.status === 'UPLOADING') && <>
                      <span className="progress-track" role="progressbar" aria-label={'Upload progress for ' + (row.file?.name || row.job?.originalFilename)}
                        aria-valuemin={0} aria-valuemax={100} aria-valuenow={row.progress}>
                        <span style={{ width: row.progress + '%' }} />
                      </span>
                      <span className="job-upload-caption">{row.uploaded ? 'Upload confirmed' : row.progress === 100 ? 'File sent. Waiting for confirmation…' : row.progress + '% uploaded'}</span>
                    </>}
                    {row.error && <span className="job-row-error">Needs attention: {row.error.message}</span>}
                    {row.job?.status === 'FAILED' && <span className="job-row-error">{row.job.error?.message || 'Conversion failed.'}</span>}
                    {row.pollNotice && <span className="job-row-poll">{row.pollNotice}</span>}
                  </button>
                </li>)}
              </ul>
              <div className="batch-list-actions">
                <button className="button button-secondary" onClick={() => exportJobList(rows)}>Save job list CSV</button>
                <span className="fine-print">{count('FAILED') + count('EXPIRED')} failed or expired</span>
              </div>
              <p className="fine-print">Statuses refresh in rounds, with a five-second pause between rounds. Save the job list before refreshing or signing out.</p>
            </>}
          </section>
        </div>

        {selected && <section className="card job-detail-card" aria-labelledby="selected-job-title">
          <div className="card-heading"><span className="section-number">03</span><h2 id="selected-job-title">Selected video</h2>
            <span className={'status-badge status-' + (job?.status || 'uploading').toLowerCase()}>{rowLabel(selected)}</span>
          </div>
          <div className="job-detail-grid">
            <div>
              <p className="task-filename">{selected.file?.name || job?.originalFilename}</p>
              {job ? <>
                <TaskTimeline job={job} operation={selected.phase} uploadPercent={selected.progress} uploaded={selected.uploaded} />
                <dl className="task-details">
                  <div><dt>Job ID</dt><dd className="task-id">{job.jobId}</dd></div>
                  <div><dt>Input size</dt><dd>{bytes(job.inputBytes)}</dd></div>
                  <div><dt>Created</dt><dd>{time(job.createdAt)}</dd></div>
                  <div><dt>Attempts</dt><dd>{job.attempts ?? 0}</dd></div>
                  {job.status === 'UPLOADING' && <div><dt>Upload window ends</dt><dd>{time(job.uploadExpiresAt)}</dd></div>}
                </dl>
              </> : <p className="task-hint">This file is selected. Upload the batch to create its jobs.</p>}
            </div>
            <div className="selected-job-actions">
              <ErrorNotice error={selected.error} />
              {job?.status === 'UPLOADING' && <p className="task-hint">{selected.uploaded ? 'Upload confirmed. This file is ready for submission.' : 'The upload is not confirmed yet. Retry with the selected file, or check an existing upload.'}</p>}
              {ACTIVE_STATUSES.includes(job?.status) && <p className="task-hint" role="status">{job.enqueuePending ? 'Waiting to enter the queue. Submission will be retried automatically.' : 'Conversion runs in the background. Progress is shown as stages, without a conversion percentage.'}</p>}
              {job?.status === 'FAILED' && <div className="notice notice-error" role="alert"><p>{job.error?.message || 'Conversion failed.'}</p><small>Error code: {job.error?.code || 'PROCESSING_FAILED'}</small></div>}
              {job?.status === 'EXPIRED' && <p className="task-hint">This job or result has expired. Add the video again to create a new job.</p>}
              {selected.pollNotice && <p className="notice notice-info" role="status">{selected.pollNotice}</p>}
              <div className="job-action-buttons">
                {selected.file && !selected.uploaded && (!job || job.status === 'UPLOADING') && selected.error
                  && <button className="button button-secondary" disabled={busy} onClick={() => batch.uploadBatch(false, [selected.id])}>Retry upload only</button>}
                {job && <button className="button button-secondary" disabled={busy} onClick={() => batch.findTask(job.jobId)}>Refresh status</button>}
                {job?.status === 'UPLOADING' && <button className="button button-secondary" disabled={busy} onClick={() => batch.checkUpload(selected.id)}>
                  {selected.uploaded ? 'Submit this job' : 'Check upload and submit'}
                </button>}
                <button className="button button-text" disabled={busy} onClick={() => batch.removeRow(selected.id)}>Remove from list</button>
              </div>
              <p className="fine-print">Removing a row, closing this page or signing out does not cancel submitted jobs. Find them again using their IDs.</p>
            </div>
          </div>
        </section>}

        {job?.status === 'SUCCEEDED' && <section className="card result-card" aria-labelledby="result-title">
          <div className="result-summary">
            <p className="eyebrow">READY TO SHARE</p>
            <h2 id="result-title">Conversion complete.</h2>
            <p className="muted">{job.originalFilename}</p>
            <dl className="result-metrics">
              <div><dt>Output size</dt><dd>{bytes(job.outputBytes)}</dd></div>
              <div><dt>File size change</dt><dd>{sizeChange(job.inputBytes, job.outputBytes)}</dd></div>
              <div><dt>Conversion time</dt><dd>{seconds(job.result?.elapsed_seconds)}</dd></div>
              <div><dt>Resolution</dt><dd>{job.result?.width && job.result?.height ? job.result.width + ' × ' + job.result.height : '—'}</dd></div>
            </dl>
            <div className="result-actions">
              <button className={'button ' + (download ? 'button-secondary' : 'button-primary')} disabled={busy || !session} onClick={() => batch.loadResult(selected.id)}>
                {selected.phase === 'result' ? 'Getting result…' : download ? 'Refresh playback link' : selected.linkStale ? 'Get a new playback link' : 'Preview result'}
              </button>
              {download && <a className="button button-primary" href={download.url} target="_blank" rel="noopener noreferrer">Open / save video ↗</a>}
            </div>
            <p className="fine-print">Result available until {time(job.resultExpiresAt)}. {download?.urlExpiresAt ? 'Current playback link expires at ' + time(download.urlExpiresAt) + '.' : 'A playback link is generated when you preview the result.'}</p>
            {download?.publiclyAccessible && <p className="task-hint">This demonstration result is accessible through a public link.</p>}
          </div>
          <div className="video-panel">
            {download ? <>
              <video key={download.url} src={download.url} controls preload="metadata"
                onError={() => batch.setError({ message: 'The video cannot play right now. Refresh the playback link, or open the video and save it locally.' })}>
                Your browser does not support video playback. Open the video to save it instead.
              </video>
              <p>Download from the player menu, or open the video and save it.</p>
            </> : <div className="video-placeholder"><FilmIcon /><p>{selected.linkStale ? 'The playback link has expired. Get a new link to continue.' : 'Select Preview result to play the converted MP4.'}</p></div>}
          </div>
        </section>}
      </main>

      <footer><span>Cloud Video Converter</span><span>Upload a batch · Follow each job · Get your results</span></footer>
    </div>
  );
}

//! Orchestration: wire watchers, scan, stabilizer, queue, and the worker.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::config::{self, ResolvedConfig, ResolvedFolder};
use crate::control::Control;
use crate::notify_ntfy::Notifier;
use crate::progress::{self, Fanout, Reporter};
use crate::queue::{self, Job, JobStatus, Queue};
use crate::server::FolderNames;
use crate::status::StatusStore;
use crate::watcher::{self, Candidate, WatcherHandle};
use crate::{encoder, mover, scan, server};

/// Watcher handles are kept alive here; runtime folder additions push new ones.
type Watchers = Arc<Mutex<Vec<WatcherHandle>>>;

type Tracked = Arc<Mutex<HashSet<PathBuf>>>;

/// Start the daemon and run until a shutdown signal.
pub async fn run(cfg: ResolvedConfig, config_path: PathBuf) -> Result<()> {
    let cfg = Arc::new(cfg);
    let queue = Arc::new(Queue::load(&cfg.state_file));
    let tracked: Tracked = Arc::new(Mutex::new(HashSet::new()));
    queue.resume(&tracked);

    let display = progress::make_reporter(&cfg, queue.clone());
    let store = Arc::new(StatusStore::new(queue::now_secs()));
    let reporter: Arc<dyn Reporter> = Arc::new(Fanout(vec![display, store.clone()]));
    let folder_names: FolderNames = Arc::new(Mutex::new(
        cfg.folders.iter().map(|f| f.name.clone()).collect(),
    ));
    let control = Arc::new(Control::new());
    server::spawn(
        &cfg.server,
        store,
        queue.clone(),
        folder_names.clone(),
        control.clone(),
    )
    .await?;

    let (tx, rx) = mpsc::channel::<Candidate>(1024);
    let watchers: Watchers = Arc::new(Mutex::new(watcher::spawn_watchers(&cfg, tx.clone())?));
    scan::spawn_scan(cfg.clone(), tx.clone());
    tokio::spawn(dispatch(
        cfg.clone(),
        queue.clone(),
        tracked.clone(),
        reporter.clone(),
        rx,
    ));

    spawn_reload(
        config_path,
        cfg.clone(),
        tx.clone(),
        watchers.clone(),
        folder_names,
        reporter.clone(),
    );

    let (sd_tx, sd_rx) = watch::channel(false);
    spawn_signal(sd_tx);
    let notifier = Notifier::new(cfg.notifications.clone());

    reporter.note(&format!(
        "hbwatch started — watching {} folder(s)",
        cfg.folders.len()
    ));
    worker_loop(
        cfg.clone(),
        queue,
        tracked,
        notifier,
        reporter,
        control,
        sd_rx,
    )
    .await;
    drop(watchers); // keep watchers alive until shutdown
    info!("hbwatch stopped");
    Ok(())
}

fn spawn_signal(tx: watch::Sender<bool>) {
    tokio::spawn(async move {
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "failed to install SIGTERM handler");
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = term.recv() => {},
        }
        info!("shutdown signal received");
        let _ = tx.send(true);
    });
}

/// Reload config on SIGHUP. Newly-added `[[folder]]` blocks start watching and
/// scanning live; changes to `[settings]`, `[server]`, `[notifications]`, or
/// existing folders are reported as needing a restart. Append-only folder
/// handling keeps every in-flight job and the queue order undisturbed.
fn spawn_reload(
    config_path: PathBuf,
    baseline: Arc<ResolvedConfig>,
    tx: Sender<Candidate>,
    watchers: Watchers,
    folder_names: FolderNames,
    reporter: Arc<dyn Reporter>,
) {
    tokio::spawn(async move {
        let mut hup = match signal(SignalKind::hangup()) {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "failed to install SIGHUP handler; config reload disabled");
                return;
            }
        };
        let mut known: HashMap<String, Arc<ResolvedFolder>> = baseline
            .folders
            .iter()
            .map(|f| (f.name.clone(), f.clone()))
            .collect();
        while hup.recv().await.is_some() {
            reporter.note("SIGHUP — reloading config");
            match config::load(&config_path).and_then(config::resolve) {
                Ok(new_cfg) => apply_reload(
                    &new_cfg,
                    &baseline,
                    &mut known,
                    &tx,
                    &watchers,
                    &folder_names,
                    &reporter,
                ),
                Err(e) => reporter.note(&format!("reload failed: {e:#} — keeping current config")),
            }
        }
    });
}

fn apply_reload(
    new_cfg: &ResolvedConfig,
    baseline: &ResolvedConfig,
    known: &mut HashMap<String, Arc<ResolvedFolder>>,
    tx: &Sender<Candidate>,
    watchers: &Watchers,
    folder_names: &FolderNames,
    reporter: &Arc<dyn Reporter>,
) {
    if new_cfg.settings != baseline.settings {
        reporter.note("note: [settings] changed — restart to apply (folders still hot-reload)");
    }
    if new_cfg.server != baseline.server {
        reporter.note("note: [server] changed — restart to apply");
    }
    if new_cfg.notifications != baseline.notifications {
        reporter.note("note: [notifications] changed — restart to apply");
    }

    let mut added = 0u32;
    for folder in &new_cfg.folders {
        match known.get(folder.name.as_str()) {
            Some(existing) if existing.as_ref() != folder.as_ref() => {
                reporter.note(&format!(
                    "note: folder '{}' changed — restart to apply",
                    folder.name
                ));
            }
            Some(_) => {} // unchanged, already watched
            None => {
                if add_folder(folder, baseline, tx, watchers, folder_names, reporter) {
                    known.insert(folder.name.clone(), folder.clone());
                    added += 1;
                }
            }
        }
    }
    for name in known.keys() {
        if !new_cfg.folders.iter().any(|f| &f.name == name) {
            reporter.note(&format!(
                "note: folder '{name}' removed from config — restart to stop watching it"
            ));
        }
    }
    match added {
        0 => reporter.note("reload: no new folders"),
        n => reporter.note(&format!("reload: {n} folder(s) added")),
    }
}

/// Start watching and scanning a folder added at runtime. Returns whether the
/// watcher started (a failure, e.g. an unmounted watch_dir, is reported and skipped).
fn add_folder(
    folder: &Arc<ResolvedFolder>,
    baseline: &ResolvedConfig,
    tx: &Sender<Candidate>,
    watchers: &Watchers,
    folder_names: &FolderNames,
    reporter: &Arc<dyn Reporter>,
) -> bool {
    match watcher::watch_folder(folder.clone(), &baseline.settings, tx.clone()) {
        Ok(handle) => {
            watchers.lock().unwrap().push(handle);
            scan::spawn_folder_scan(
                folder.clone(),
                baseline.settings.rescan_interval_secs,
                tx.clone(),
            );
            folder_names.lock().unwrap().push(folder.name.clone());
            reporter.note(&format!(
                "added folder '{}' — watching {} (-Z \"{}\")",
                folder.name,
                folder.watch_dir.display(),
                folder.preset_name
            ));
            true
        }
        Err(e) => {
            reporter.note(&format!(
                "could not watch new folder '{}': {e:#}",
                folder.name
            ));
            false
        }
    }
}

/// Consume candidate paths, dedupe, and spawn a stabilizer per new file.
async fn dispatch(
    cfg: Arc<ResolvedConfig>,
    queue: Arc<Queue>,
    tracked: Tracked,
    reporter: Arc<dyn Reporter>,
    mut rx: Receiver<Candidate>,
) {
    while let Some(candidate) = rx.recv().await {
        if !eligible(&cfg, &candidate) {
            continue;
        }
        if !claim(&tracked, &candidate.path) {
            continue;
        }
        tokio::spawn(stabilize(
            cfg.clone(),
            queue.clone(),
            tracked.clone(),
            reporter.clone(),
            candidate,
        ));
    }
}

fn claim(tracked: &Tracked, path: &Path) -> bool {
    tracked.lock().unwrap().insert(path.to_path_buf())
}

fn release(tracked: &Tracked, path: &Path) {
    tracked.lock().unwrap().remove(path);
}

/// Filter out files we should never enqueue (wrong type, temp, already done).
fn eligible(cfg: &ResolvedConfig, candidate: &Candidate) -> bool {
    let path = &candidate.path;
    path.is_file()
        && extension_allowed(cfg, path)
        && !is_ignored_name(path)
        && !output_exists(&candidate.folder, path)
}

fn extension_allowed(cfg: &ResolvedConfig, path: &Path) -> bool {
    match path.extension().and_then(|e| e.to_str()) {
        Some(ext) => {
            let lower = ext.to_ascii_lowercase();
            cfg.settings
                .extensions
                .iter()
                .any(|e| e.eq_ignore_ascii_case(&lower))
        }
        None => false,
    }
}

fn is_ignored_name(path: &Path) -> bool {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    name.starts_with('.')
        || [
            ".tmp",
            ".part",
            ".partial",
            ".download",
            ".crdownload",
            ".hbtmp",
        ]
        .iter()
        .any(|suffix| name.ends_with(suffix))
}

fn output_exists(folder: &ResolvedFolder, input: &Path) -> bool {
    output_path_for(folder, input).exists()
}

/// `<output_dir>/<input stem>.<output_extension>`, or with `title_subdir`
/// `<output_dir>/<input stem>/<input stem>.<output_extension>`.
pub fn output_path_for(folder: &ResolvedFolder, input: &Path) -> PathBuf {
    let stem = input.file_stem().unwrap_or_default().to_string_lossy();
    let dir = match folder.title_subdir {
        true => folder.output_dir.join(stem.as_ref()),
        false => folder.output_dir.clone(),
    };
    dir.join(format!("{stem}.{}", folder.output_extension))
}

/// Wait for the file to stop changing, then enqueue it.
async fn stabilize(
    cfg: Arc<ResolvedConfig>,
    queue: Arc<Queue>,
    tracked: Tracked,
    reporter: Arc<dyn Reporter>,
    candidate: Candidate,
) {
    tokio::time::sleep(Duration::from_secs(cfg.settings.debounce_secs)).await;
    let stable = wait_stable(
        &candidate.path,
        cfg.settings.stabilize_interval_secs,
        cfg.settings.stabilize_checks,
    )
    .await;
    if !stable {
        release(&tracked, &candidate.path);
        return;
    }
    let folder = candidate.folder.as_ref();
    let output = output_path_for(folder, &candidate.path);
    let job = queue::new_job(folder, candidate.path.clone(), output);
    reporter.note(&format!(
        "queued: {} [{}]",
        file_name(&candidate.path),
        folder.name
    ));
    queue.push(job);
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Poll file size until unchanged for `checks` consecutive reads.
async fn wait_stable(path: &Path, interval_secs: u64, checks: u32) -> bool {
    let mut last: Option<u64> = None;
    let mut stable = 0u32;
    loop {
        let size = match tokio::fs::metadata(path).await {
            Ok(meta) => meta.len(),
            Err(_) => break false,
        };
        stable = match last {
            Some(prev) if prev == size => stable + 1,
            _ => 0,
        };
        if stable >= checks {
            break true;
        }
        last = Some(size);
        tokio::time::sleep(Duration::from_secs(interval_secs)).await;
    }
}

/// Drain the queue serially until shutdown.
async fn worker_loop(
    cfg: Arc<ResolvedConfig>,
    queue: Arc<Queue>,
    tracked: Tracked,
    notifier: Notifier,
    reporter: Arc<dyn Reporter>,
    control: Arc<Control>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut batch_count = 0u64;
    let mut batch_start: Option<Instant> = None;
    while !*shutdown.borrow() {
        if !wait_while_paused(&control, &reporter, &mut shutdown).await {
            break;
        }
        match queue.take_next() {
            None => {
                fire_drain_if_needed(&notifier, &reporter, &mut batch_count, &mut batch_start)
                    .await;
                wait_for_work(&queue, &mut shutdown).await;
            }
            Some(job) => {
                if !wait_until_ready(&job, &reporter, &mut shutdown).await {
                    break;
                }
                if !wait_for_mount(&job, &reporter, &control, &cfg, &mut shutdown).await {
                    break;
                }
                batch_start.get_or_insert_with(Instant::now);
                reporter.job_start(
                    &file_name(&job.input_path),
                    &job.folder_name,
                    batch_count,
                    queue.pending_len(),
                );
                match run_one(
                    &cfg,
                    &queue,
                    &tracked,
                    &notifier,
                    &reporter,
                    &control,
                    job,
                    &mut shutdown,
                )
                .await
                {
                    Outcome::Interrupted => break,
                    Outcome::Retried | Outcome::Skipped => {}
                    Outcome::Terminal => batch_count += 1,
                }
            }
        }
    }
}

/// The result of attempting one job.
enum Outcome {
    /// Finished for good (encoded, or failed past max attempts).
    Terminal,
    /// Failed but re-queued for another attempt.
    Retried,
    /// Shutdown interrupted the encode; the job stays in-flight to resume.
    Interrupted,
    /// Abandoned via the control API; the input was moved to `failed/`.
    Skipped,
}

/// Block while the control gate is closed. Returns false if shutdown arrived first.
async fn wait_while_paused(
    control: &Control,
    reporter: &Arc<dyn Reporter>,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    let mut paused = control.paused_rx();
    if !*paused.borrow_and_update() {
        return true;
    }
    reporter.note("paused — not starting new encodes until resumed");
    loop {
        tokio::select! {
            changed = paused.changed() => {
                if changed.is_err() || !*paused.borrow_and_update() {
                    reporter.note("resumed");
                    return true;
                }
            }
            _ = shutdown.changed() => return false,
        }
    }
}

/// Whether the job's watch dir and output dir are both reachable right now.
/// Both live on the share, so either one vanishing means the mount is gone.
/// Checks the configured output dir, not the output's parent: a per-title
/// subdir legitimately doesn't exist until the encode creates it.
fn mount_ok(job: &Job) -> bool {
    dir_present(&job.input_path) && job.output_root().is_dir()
}

fn dir_present(file: &Path) -> bool {
    file.parent().is_some_and(Path::is_dir)
}

/// Hold the worker while the job's share is unreachable, polling until it
/// returns. Never fails the job. Returns false on shutdown.
async fn wait_for_mount(
    job: &Job,
    reporter: &Arc<dyn Reporter>,
    control: &Control,
    cfg: &ResolvedConfig,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    if mount_ok(job) {
        return true;
    }
    let dir = job
        .input_path
        .parent()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    warn!(job = %job.id, %dir, "mount unavailable; holding the queue");
    reporter.note(&format!("mount unavailable — waiting for {dir}"));
    control.set_mount_down(true);
    let poll = Duration::from_secs(cfg.settings.mount_poll_secs.max(1));
    loop {
        tokio::select! {
            _ = tokio::time::sleep(poll) => {
                if mount_ok(job) {
                    control.set_mount_down(false);
                    info!(job = %job.id, "mount back; resuming encodes");
                    reporter.note("mount back — resuming encodes");
                    return true;
                }
            }
            _ = shutdown.changed() => {
                control.set_mount_down(false);
                return false;
            }
        }
    }
}

/// Honor a job's `retry_after` delay, aborting early on shutdown.
async fn wait_until_ready(
    job: &Job,
    reporter: &Arc<dyn Reporter>,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    let wait = job
        .retry_after
        .and_then(|t| t.checked_sub(queue::now_secs()))
        .unwrap_or(0);
    if wait == 0 {
        return true;
    }
    reporter.note(&format!("retry in {wait}s: {}", file_name(&job.input_path)));
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(wait)) => true,
        _ = shutdown.changed() => false,
    }
}

async fn wait_for_work(queue: &Queue, shutdown: &mut watch::Receiver<bool>) {
    tokio::select! {
        _ = queue.work.notified() => {},
        _ = shutdown.changed() => {},
    }
}

/// Process one job to a terminal/retry outcome, unless shutdown interrupts it.
async fn run_one(
    cfg: &ResolvedConfig,
    queue: &Queue,
    tracked: &Tracked,
    notifier: &Notifier,
    reporter: &Arc<dyn Reporter>,
    control: &Control,
    job: Job,
    shutdown: &mut watch::Receiver<bool>,
) -> Outcome {
    tokio::select! {
        result = process_job(cfg, &job, reporter, control) => {
            finish(cfg, queue, tracked, notifier, reporter, job, result).await
        }
        _ = control.skip.notified() => {
            // Dropping the encode future kills HandBrakeCLI (kill_on_drop).
            info!(job = %job.id, "skip requested; abandoning encode");
            after_skip(queue, tracked, reporter, &job).await;
            Outcome::Skipped
        }
        _ = shutdown.changed() => {
            info!(job = %job.id, "shutdown during encode; will resume on restart");
            Outcome::Interrupted
        }
    }
}

/// Clean up after a skipped job: clear in-flight, drop the temp file, and move the
/// input to `failed/` so rescans don't re-queue it. Not counted as processed or failed.
async fn after_skip(queue: &Queue, tracked: &Tracked, reporter: &Arc<dyn Reporter>, job: &Job) {
    queue.complete();
    mover::discard_temp(job).await;
    release(tracked, &job.input_path);
    let name = file_name(&job.input_path);
    match mover::move_to_failed(&job.input_path, &job.failed_dir, "skipped via control API").await {
        Ok(dest) => reporter.note(&format!("skipped (moved to {}): {name}", dest.display())),
        Err(e) => {
            warn!(job = %job.id, error = %e, "could not move skipped input aside");
            reporter.note(&format!("skipped: {name}"));
        }
    }
    reporter.batch_idle();
}

/// Clear the in-flight job and route success vs. failure.
async fn finish(
    cfg: &ResolvedConfig,
    queue: &Queue,
    tracked: &Tracked,
    notifier: &Notifier,
    reporter: &Arc<dyn Reporter>,
    job: Job,
    result: Result<()>,
) -> Outcome {
    queue.complete();
    match result {
        Ok(()) => {
            release(tracked, &job.input_path);
            reporter.job_done(true);
            reporter.note(&format!("done: {}", file_name(&job.input_path)));
            notifier.item_complete(&job).await;
            Outcome::Terminal
        }
        Err(e) => handle_failure(cfg, queue, tracked, notifier, reporter, job, e).await,
    }
}

/// Decide whether a failed job retries or is moved aside for good.
async fn handle_failure(
    cfg: &ResolvedConfig,
    queue: &Queue,
    tracked: &Tracked,
    notifier: &Notifier,
    reporter: &Arc<dyn Reporter>,
    job: Job,
    error: anyhow::Error,
) -> Outcome {
    let attempts = job.attempts + 1;
    let max = cfg.settings.max_attempts;
    match classify(mount_ok(&job), attempts, max) {
        FailureAction::MountDown => {
            // HandBrake dies instantly when the share vanishes; that is not a
            // real attempt. Put the job back untouched and let the worker's
            // mount gate hold the queue until the share returns.
            warn!(job = %job.id, error = %error, "encode failed while mount is down; will retry when it returns");
            let name = file_name(&job.input_path);
            let mut retry = job;
            retry.status = JobStatus::Pending;
            retry.retry_after = None;
            reporter.job_requeued();
            reporter.note(&format!(
                "mount lost during encode — {name} will retry when the share is back"
            ));
            queue.push(retry);
            Outcome::Retried
        }
        FailureAction::Retry => {
            warn!(job = %job.id, attempts, max, error = %error, "encode attempt failed");
            let name = file_name(&job.input_path);
            let retry = retry_job(job, attempts, cfg.settings.retry_delay_secs);
            reporter.job_requeued();
            reporter.note(&format!("retry {attempts}/{max}: {name} — {error}"));
            queue.push(retry);
            Outcome::Retried
        }
        FailureAction::GiveUp => {
            warn!(job = %job.id, attempts, max, error = %error, "encode attempt failed");
            release(tracked, &job.input_path);
            reporter.job_done(false);
            give_up(&job, &error.to_string(), reporter).await;
            notifier.failure(&job, &error.to_string()).await;
            Outcome::Terminal
        }
    }
}

/// Whether a failed job (with `attempts` tries made) should retry.
fn decide(attempts: u32, max: u32) -> FailureAction {
    match attempts < max {
        true => FailureAction::Retry,
        false => FailureAction::GiveUp,
    }
}

/// Route a failure: a missing mount is never counted against the job.
fn classify(mount_ok: bool, attempts: u32, max: u32) -> FailureAction {
    match mount_ok {
        false => FailureAction::MountDown,
        true => decide(attempts, max),
    }
}

#[derive(Debug, PartialEq)]
enum FailureAction {
    Retry,
    GiveUp,
    /// The share is gone; requeue without counting an attempt.
    MountDown,
}

fn retry_job(mut job: Job, attempts: u32, delay: u64) -> Job {
    job.attempts = attempts;
    job.status = JobStatus::Pending;
    job.retry_after = Some(queue::now_secs() + delay);
    job
}

/// Move a permanently-failed input to its `failed/` dir with an error sidecar.
async fn give_up(job: &Job, reason: &str, reporter: &Arc<dyn Reporter>) {
    let name = file_name(&job.input_path);
    match mover::move_to_failed(&job.input_path, &job.failed_dir, reason).await {
        Ok(dest) => reporter.note(&format!("FAILED (moved to {}): {name}", dest.display())),
        Err(e) => {
            warn!(job = %job.id, error = %e, "could not move failed input aside");
            reporter.note(&format!("FAILED: {name}"));
        }
    }
}

async fn fire_drain_if_needed(
    notifier: &Notifier,
    reporter: &Arc<dyn Reporter>,
    count: &mut u64,
    start: &mut Option<Instant>,
) {
    if *count > 0 {
        let secs = start.map(|s| s.elapsed().as_secs()).unwrap_or(0);
        reporter.batch_idle();
        reporter.note(&format!("queue empty — {} item(s) in {secs}s", *count));
        notifier.queue_drain(*count, secs).await;
        *count = 0;
        *start = None;
    }
}

async fn process_job(
    cfg: &ResolvedConfig,
    job: &Job,
    reporter: &Arc<dyn Reporter>,
    control: &Control,
) -> Result<()> {
    let temp = mover::temp_path(&job.output_path);
    let result = encode_and_move(cfg, job, &temp, reporter, control).await;
    if result.is_err() {
        mover::discard_temp(job).await;
    }
    result
}

async fn encode_and_move(
    cfg: &ResolvedConfig,
    job: &Job,
    temp: &Path,
    reporter: &Arc<dyn Reporter>,
    control: &Control,
) -> Result<()> {
    encoder::run(&cfg.settings, job, temp, reporter, control).await?;
    mover::finalize(job, temp).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_retry(attempts: u32, max: u32) -> bool {
        matches!(decide(attempts, max), FailureAction::Retry)
    }

    #[test]
    fn retries_until_max_then_gives_up() {
        // max_attempts = 3 → try 1 and 2 retry, the 3rd gives up.
        assert!(is_retry(1, 3));
        assert!(is_retry(2, 3));
        assert!(!is_retry(3, 3));
    }

    #[test]
    fn max_attempts_one_never_retries() {
        assert!(!is_retry(1, 1));
    }

    #[test]
    fn mount_loss_is_not_an_attempt() {
        assert_eq!(classify(false, 1, 3), FailureAction::MountDown);
        assert_eq!(classify(false, 3, 3), FailureAction::MountDown);
        assert_eq!(classify(true, 1, 3), FailureAction::Retry);
        assert_eq!(classify(true, 3, 3), FailureAction::GiveUp);
    }

    fn job_at(input: &Path, output: &Path) -> Job {
        Job {
            id: uuid::Uuid::new_v4(),
            input_path: input.to_path_buf(),
            folder_name: "f".into(),
            preset_file: PathBuf::new(),
            preset_name: "p".into(),
            output_path: output.to_path_buf(),
            output_dir: output.parent().unwrap().to_path_buf(),
            originals_dir: PathBuf::new(),
            failed_dir: PathBuf::new(),
            status: JobStatus::Pending,
            attempts: 0,
            retry_after: None,
            enqueued_at: 0,
        }
    }

    #[test]
    fn mount_ok_requires_both_dirs() {
        let tmp = tempfile::tempdir().unwrap();
        let present_in = tmp.path().join("in.mkv");
        let present_out = tmp.path().join("out.mkv");
        let gone_in = tmp.path().join("missing/in.mkv");
        let gone_out = tmp.path().join("missing/out.mkv");
        assert!(mount_ok(&job_at(&present_in, &present_out)));
        assert!(!mount_ok(&job_at(&gone_in, &present_out)));
        assert!(!mount_ok(&job_at(&present_in, &gone_out)));
    }

    #[test]
    fn mount_ok_ignores_not_yet_created_title_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let input = tmp.path().join("in.mkv");
        let mut job = job_at(
            &input,
            &tmp.path().join("Peasant (1976)/Peasant (1976).mkv"),
        );
        job.output_dir = tmp.path().to_path_buf();
        assert!(mount_ok(&job), "a missing title dir is not a missing mount");
        job.output_dir = tmp.path().join("gone");
        assert!(!mount_ok(&job), "a missing output root still is");
    }

    #[test]
    fn legacy_job_without_output_dir_checks_output_parent() {
        let tmp = tempfile::tempdir().unwrap();
        let json = format!(
            r#"{{"id":"{}","input_path":"{in_}","folder_name":"f","preset_file":"","preset_name":"p",
                "output_path":"{out}","originals_dir":"","status":"Pending","attempts":0,"enqueued_at":0}}"#,
            uuid::Uuid::new_v4(),
            in_ = tmp.path().join("in.mkv").display(),
            out = tmp.path().join("out.mkv").display(),
        );
        let job: Job = serde_json::from_str(&json).unwrap();
        assert_eq!(job.output_root(), tmp.path());
        assert!(mount_ok(&job));
    }

    fn folder(title_subdir: bool) -> ResolvedFolder {
        ResolvedFolder {
            name: "f".into(),
            watch_dir: PathBuf::from("/in"),
            output_dir: PathBuf::from("/media/encoded"),
            originals_dir: PathBuf::new(),
            failed_dir: PathBuf::new(),
            output_extension: "mkv".into(),
            title_subdir,
            preset_file: PathBuf::new(),
            preset_name: "p".into(),
        }
    }

    #[test]
    fn output_path_flat_or_per_title() {
        let input = Path::new("/in/Peasant (1976).mkv");
        assert_eq!(
            output_path_for(&folder(false), input),
            PathBuf::from("/media/encoded/Peasant (1976).mkv")
        );
        assert_eq!(
            output_path_for(&folder(true), input),
            PathBuf::from("/media/encoded/Peasant (1976)/Peasant (1976).mkv")
        );
    }

    #[test]
    fn is_ignored_name_skips_temp_and_hidden() {
        assert!(is_ignored_name(Path::new("/x/.hidden.mkv")));
        assert!(is_ignored_name(Path::new("/x/movie.mkv.part")));
        assert!(is_ignored_name(Path::new("/x/clip.mp4.hbtmp")));
        assert!(!is_ignored_name(Path::new("/x/movie.mkv")));
    }
}

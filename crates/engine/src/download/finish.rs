//! A download's end: a published checksum looked for meanwhile, the finished file checked,
//! and put in its place.

use super::*;

impl Job<'_> {
    /// Checks the file, all of it on the disk now (`got`: its size and the bytes resumed), and
    /// puts it in its place.
    pub(crate) async fn complete(
        &self,
        got: (u64, u64),
        discovery: &mut JoinSet<Option<crate::discover::Found>>,
        progress: Option<&watch::Sender<Progress>>,
        cancel: &CancellationToken,
    ) -> Result<Outcome> {
        let (size, resumed_from) = got;
        if let Some(pieces) = &self.opts.pieces {
            let urls: Vec<String> = std::iter::once(self.req.url.clone())
                .chain(self.req.mirrors.iter().cloned())
                .collect();
            crate::pieces::repair(self.http, &urls, self.part, size, pieces, progress, cancel)
                .await?;
        }
        let (checksum, checksum_from) = checksum(self.opts, discovery, cancel).await?;
        let (structure, moved_to) = check_and_place(
            self,
            &self.req.output,
            checksum.as_ref(),
            checksum_from.clone(),
            progress,
            cancel,
        )
        .await?;
        Ok(Outcome {
            size,
            resumed_from,
            elapsed: Duration::ZERO,
            checksum,
            checksum_from,
            structure,
            moved_to,
        })
    }
}

/// The search for a published checksum, when none was given: it waits for `size_rx` to say
/// the file is not small.
pub(crate) fn look_for_checksum(
    req: &Request,
    opts: &Options,
    http: &Http,
    mut size_rx: watch::Receiver<Option<Option<u64>>>,
) -> JoinSet<Option<crate::discover::Found>> {
    let mut discovery = JoinSet::new();
    if opts.checksum.is_none() && opts.find_checksum {
        let names: Vec<String> = crate::name::from_url(&req.url)
            .into_iter()
            .chain(
                req.output
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned()),
            )
            .collect();
        let search =
            crate::discover::discover(http.clone(), http_config(&[], opts), req.url.clone(), names);
        discovery.spawn(async move {
            let size = (*size_rx.wait_for(Option::is_some).await.ok()?).flatten();
            if size.is_some_and(|s| s < FIND_CHECKSUM_FROM) {
                return None;
            }
            search.await
        });
    }
    discovery
}

/// Whether to go on from what is on the disk after a server that sent parts of the file
/// answered with the whole of it: one such answer (a CDN's cache miss) is no reason to throw
/// away what is there. Yes while each try adds something to `kept`, the bytes there before.
pub(crate) fn worth_asking_again(state_path: &Path, kept: &mut u64) -> bool {
    const WORTH: u64 = 1 << 20;
    let have = State::load(state_path).map_or(0, |s| {
        s.segments.iter().map(|s| s.written - s.start).sum::<u64>()
    });
    let more = have >= *kept + WORTH;
    *kept = have;
    if more {
        tracing::warn!("a request for a part got the whole file; asking once more");
    }
    more
}

/// The checksum the finished file is checked against, and where it came from: the one given,
/// else one the publisher posted (waiting for the search to end), else the page's.
async fn checksum(
    opts: &Options,
    discovery: &mut JoinSet<Option<crate::discover::Found>>,
    cancel: &CancellationToken,
) -> Result<(Option<Checksum>, Option<String>)> {
    Ok(match &opts.checksum {
        Some(c) => (Some(c.clone()), opts.checksum_from.clone()),
        None => {
            let found = tokio::select! {
                f = discovery.join_next() => f.and_then(Result::ok).flatten(),
                () = cancel.cancelled() => return Err(Error::Cancelled),
            };
            match (found, &opts.page_checksum) {
                (Some(f), _) => (Some(f.checksum), Some(f.from)),
                (None, Some(page)) => (Some(page.clone()), Some(crate::FROM_PAGE.to_owned())),
                (None, None) => (None, None),
            }
        }
    })
}

/// Checks a finished part (by its checksum, or else by its structure when asked) and puts it
/// in place; how its structure checked out, and where it went when not to `output`.
async fn check_and_place(
    job: &Job<'_>,
    output: &Path,
    checksum: Option<&Checksum>,
    checksum_from: Option<String>,
    progress: Option<&watch::Sender<Progress>>,
    cancel: &CancellationToken,
) -> Result<(Option<crate::structure::Checked>, Option<PathBuf>)> {
    let structure = match checksum {
        None if job.opts.check_structure && job.opts.pieces.is_none() => {
            let urls: Vec<String> = std::iter::once(job.req.url.clone())
                .chain(job.req.mirrors.iter().cloned())
                .collect();
            crate::structure::repair(job.http, &urls, job.part, progress, cancel).await?
        }
        _ => None,
    };
    if let Some(want) = checksum {
        match verify(job.part, want, checksum_from.as_deref(), progress, cancel).await {
            // Interrupted: the complete part and its state stay, so the next
            // attempt only verifies again.
            Err(Error::Cancelled) => return Err(Error::Cancelled),
            // Keep the file for inspection; downloading again starts over.
            Err(Error::ChecksumMismatch {
                expected, actual, ..
            }) => {
                let moved_to = crate::place::put(job.part, output, Conflict::Rename)?;
                std::fs::remove_file(job.state_path).ok();
                mark(moved_to.as_deref().unwrap_or(output), job.req, job.opts);
                return Err(Error::ChecksumMismatch {
                    expected,
                    actual,
                    origin: checksum_from,
                    moved_to,
                });
            }
            other => other?,
        }
    }
    let moved_to = crate::place::put(job.part, output, job.opts.conflict)?;
    std::fs::remove_file(job.state_path).ok();
    mark(moved_to.as_deref().unwrap_or(output), job.req, job.opts);
    if let Some(p) = progress {
        p.send_modify(|p| p.phase = Phase::Done);
    }
    Ok((structure, moved_to))
}

/// The Mark of the Web for a finished file, with the address it came from in the end (a
/// mirror, when the download's own URL failed).
fn mark(output: &Path, req: &Request, opts: &Options) {
    if opts.mark_of_the_web {
        crate::mark_of_the_web(output, &req.url, &req.headers);
    }
}

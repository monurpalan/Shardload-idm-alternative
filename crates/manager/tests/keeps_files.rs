//! What a download must never cost the user: files that are not its own, and what it already
//! downloaded.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{Request, Response};
use common::*;
use shardload_engine::Conflict;
use shardload_manager::rescue::Rescue;
use shardload_manager::{Config, ErrorKind, Manager, Status};

type Answer = Response<Body>;

/// A server that answers every request with what `f` says.
async fn serve(f: impl Fn(&Request<Body>) -> Answer + Send + Sync + 'static) -> String {
    let f = Arc::new(f);
    let app = axum::Router::new().fallback(move |r: Request<Body>| {
        let f = Arc::clone(&f);
        async move { f(&r) }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("http://{addr}")
}

/// `data` at `rate` bytes a second.
fn slowly(data: Vec<u8>, rate: usize) -> Body {
    const STEP: usize = 16 << 10;
    let wait = Duration::from_secs_f64(STEP as f64 / rate as f64);
    Body::from_stream(futures_util::stream::unfold(
        (data, 0),
        move |(data, at)| async move {
            if at >= data.len() {
                return None;
            }
            tokio::time::sleep(wait).await;
            let end = (at + STEP).min(data.len());
            let piece = Bytes::copy_from_slice(&data[at..end]);
            Some((Ok::<_, std::io::Error>(piece), (data, end)))
        },
    ))
}

/// The file's part `r` asks for, or all of it without `ranges`.
fn file(r: &Request<Body>, data: &[u8], rate: usize, ranges: bool) -> Answer {
    let asked = r
        .headers()
        .get("range")
        .filter(|_| ranges)
        .and_then(|h| h.to_str().ok()?.strip_prefix("bytes=")?.split_once('-'))
        .map(|(a, b)| {
            let start: usize = a.parse().expect("range");
            (start, b.parse().map_or(data.len(), |b: usize| b + 1))
        });
    let answer = Response::builder()
        .header("etag", "\"one\"")
        .header("content-type", "application/octet-stream");
    match asked {
        Some((start, end)) => answer
            .status(206)
            .header(
                "content-range",
                format!("bytes {start}-{}/{}", end - 1, data.len()),
            )
            .header("content-length", end - start)
            .body(slowly(data[start..end].to_vec(), rate)),
        None => answer
            .header("content-length", data.len())
            .body(slowly(data.to_vec(), rate)),
    }
    .expect("answer")
}

fn sign_in_page() -> Answer {
    let page = "<!DOCTYPE html><html><head><title>Sign in</title></head><body></body></html>";
    Response::builder()
        .header("content-type", "text/html")
        .header("content-length", page.len())
        .body(Body::from(page))
        .expect("page")
}

fn bytes(len: u64) -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

async fn open(w: &WorkDir, conflict: Conflict) -> Manager {
    std::fs::create_dir_all(w.path().join("downloads")).expect("folder");
    let config = Config {
        conflict,
        ..w.config(2)
    };
    Manager::open(&w.db(), config).await.expect("open")
}

fn is_mine(path: &Path) -> bool {
    std::fs::read(path).is_ok_and(|b| b == b"mine")
}

/// Bytes of a running download, as the list has them.
async fn wait_received(m: &Manager, id: i64, bytes: u64) {
    wait_for(m, id, 30, |t| t.received >= bytes).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_web_page_instead_of_the_file_leaves_its_neighbours() {
    let base = serve(|_| sign_in_page()).await;
    let w = WorkDir::new("keeps-neighbours");
    let m = open(&w, Conflict::Rename).await;
    let dir = w.path().join("downloads");
    let mine = ["film.en.vtt", "film.mkv.part", "film.f1.mp4", "film.ytdl"];
    for name in mine {
        std::fs::write(dir.join(name), b"mine").expect("write");
    }
    let t = m
        .add(new_task(format!("{base}/film.mp4")))
        .await
        .expect("add");
    let t = wait_for(&m, t.id, 30, |t| t.status == Status::Error).await;
    assert_eq!(t.error_kind, Some(ErrorKind::Expired));
    assert!(!dir.join("film.mp4").exists(), "the page is not kept");
    for name in mine {
        assert!(is_mine(&dir.join(name)), "{name}");
    }
    m.remove(t.id, true).await.expect("remove");
    for name in mine {
        assert!(is_mine(&dir.join(name)), "{name} after the removal");
    }
    m.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_took_the_name_meanwhile_is_kept() {
    let data = Arc::new(bytes(MB));
    let served = Arc::clone(&data);
    let base = serve(move |r| file(r, &served, 100 << 10, true)).await;
    let w = WorkDir::new("keeps-newcomer");
    let m = open(&w, Conflict::Rename).await;
    let path = w.path().join("downloads").join("report.bin");
    let t = m
        .add(new_task(format!("{base}/report.bin")))
        .await
        .expect("add");
    let part = path.with_file_name("report.bin.shardload-part");
    wait_for(&m, t.id, 30, |_| part.exists()).await;
    assert!(!path.exists());
    std::fs::write(&path, b"mine").expect("write");
    let t = wait_done(&m, t.id).await;
    assert!(is_mine(&path));
    let to = path.with_file_name("report (1).bin");
    assert_eq!(t.path.as_deref(), Some(to.as_path()));
    assert_eq!(t.name.as_deref(), Some("report (1).bin"));
    assert_eq!(t.size, Some(MB));
    assert!(std::fs::read(&to).expect("read") == *data);
    let history = m.history().await.expect("history");
    assert_eq!(history[0].path, to, "the history has it where it is");
    // Its own file goes with it, not the other.
    m.remove(t.id, true).await.expect("remove");
    assert!(!to.exists());
    assert!(is_mine(&path));
    m.close().await;
}

/// The name is taken while the download is paused, and it is then removed with its files.
#[tokio::test(flavor = "multi_thread")]
async fn removing_an_unfinished_download_leaves_the_file_at_its_name() {
    let data = bytes(8 * MB);
    let base = serve(move |r| file(r, &data, 300 << 10, true)).await;
    for conflict in [Conflict::Rename, Conflict::Overwrite] {
        let w = WorkDir::new(&format!("keeps-unfinished-{conflict:?}"));
        let m = open(&w, conflict).await;
        let dir = w.path().join("downloads");
        let path = dir.join("thesis.bin");
        if conflict == Conflict::Overwrite {
            std::fs::write(&path, b"mine").expect("write");
        }
        let t = m
            .add(new_task(format!("{base}/thesis.bin")))
            .await
            .expect("add");
        wait_received(&m, t.id, 1).await;
        m.pause(t.id).await.expect("pause");
        std::fs::write(&path, b"mine").expect("write");
        m.remove(t.id, true).await.expect("remove");
        assert!(is_mine(&path), "{conflict:?}");
        let left = std::fs::read_dir(&dir).expect("list").count();
        assert_eq!(left, 1, "{conflict:?}: its partial data goes");
        m.close().await;
    }
}

/// A file that fails its checksum does not take the place of one that was there, and is
/// itself replaced when the download is started again. (The second time, the file already
/// there makes it a zsync download, which checks the checksum too.)
#[tokio::test(flavor = "multi_thread")]
async fn a_file_with_a_wrong_checksum_replaces_nothing() {
    let base = start_server().await;
    let w = WorkDir::new("keeps-from-mismatch");
    let m = open(&w, Conflict::Overwrite).await;
    let path = w.path().join("downloads").join("x.bin");
    std::fs::write(&path, b"mine").expect("write");
    let mut new = new_task(format!("{base}/file/x.bin?size=64K"));
    new.checksum = Some(format!("sha256:{}", "0".repeat(64)));
    let t = m.add(new).await.expect("add");
    let bad = path.with_file_name("x (1).bin");
    for _ in 0..2 {
        let t = wait_for(&m, t.id, 30, |t| t.status == Status::Error).await;
        assert_eq!(t.error_kind, Some(ErrorKind::Checksum));
        assert!(is_mine(&path));
        assert_eq!(t.path.as_deref(), Some(bad.as_path()));
        assert!(bad.exists(), "kept to look at");
        assert!(!path.with_file_name("x (2).bin").exists());
        m.start(t.id).await.expect("start");
    }
    wait_for(&m, t.id, 30, |t| t.status == Status::Error).await;
    m.remove(t.id, true).await.expect("remove");
    assert!(!bad.exists());
    assert!(is_mine(&path));
    m.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescue_that_gets_a_sign_in_page_keeps_the_browsers_file() {
    let base = serve(|_| sign_in_page()).await;
    let w = WorkDir::new("keeps-rescued");
    let m = open(&w, Conflict::Rename).await;
    let browser = w.path().join("browser");
    std::fs::create_dir_all(&browser).expect("folder");
    let partial = browser.join("big.bin.crdownload");
    let data = bytes(2 * MB);
    std::fs::write(&partial, &data).expect("write");
    let r = m
        .rescue(Rescue {
            url: format!("{base}/big.bin"),
            target: browser.join("big.bin"),
            received: 2 * MB,
            size: Some(10 * MB),
            ..Rescue::default()
        })
        .await
        .expect("rescue");
    assert_eq!(r.kept, 0);
    assert!(
        r.why.as_deref().is_some_and(|w| w.contains("web page")),
        "{:?}",
        r.why
    );
    assert!(std::fs::read(&partial).is_ok_and(|b| b == data));
    m.close().await;
}

/// A link that expired while the download was paused answers with a sign-in page: what is
/// here stays, and a working link goes on from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_sign_in_page_on_resume_keeps_what_was_downloaded() {
    let data = Arc::new(bytes(6 * MB));
    let expired = Arc::new(AtomicUsize::new(0));
    let (served, gone) = (Arc::clone(&data), Arc::clone(&expired));
    let base = serve(move |r| match gone.load(SeqCst) {
        1 => sign_in_page(),
        _ => file(r, &served, 600 << 10, true),
    })
    .await;
    let w = WorkDir::new("keeps-progress");
    let m = open(&w, Conflict::Rename).await;
    let t = m
        .add(new_task(format!("{base}/big.bin")))
        .await
        .expect("add");
    wait_received(&m, t.id, 3 * MB).await;
    m.pause(t.id).await.expect("pause");
    let had = m.get(t.id).await.expect("get").received;

    expired.store(1, SeqCst);
    m.start(t.id).await.expect("start");
    let failed = wait_for(&m, t.id, 30, |t| t.status == Status::Error).await;
    assert_eq!(
        failed.error_kind,
        Some(ErrorKind::Expired),
        "{:?}",
        failed.error
    );
    assert_eq!(failed.received, had);
    let path = failed.path.expect("path");
    assert!(!path.exists());
    assert!(path.with_file_name("big.bin.shardload-part").exists());

    expired.store(0, SeqCst);
    m.start(t.id).await.expect("start");
    let done = wait_done(&m, t.id).await;
    assert_eq!(done.path.as_deref(), Some(path.as_path()));
    assert!(std::fs::read(&path).expect("read") == *data);
    m.close().await;
}

/// One answer with the whole file to a request for a part (a CDN's cache miss) does not
/// throw away what was downloaded.
#[tokio::test(flavor = "multi_thread")]
async fn one_whole_answer_on_resume_keeps_what_was_downloaded() {
    let data = Arc::new(bytes(6 * MB));
    let whole = Arc::new(AtomicUsize::new(0));
    let from_start = Arc::new(AtomicUsize::new(0));
    let (served, once, starts) = (
        Arc::clone(&data),
        Arc::clone(&whole),
        Arc::clone(&from_start),
    );
    let base = serve(move |r| {
        let ranges = once.swap(0, SeqCst) == 0;
        if r.headers().get("range").is_none_or(|h| h == "bytes=0-") {
            starts.fetch_add(1, SeqCst);
        }
        file(r, &served, 600 << 10, ranges)
    })
    .await;
    let w = WorkDir::new("keeps-progress-whole");
    let m = open(&w, Conflict::Rename).await;
    let t = m
        .add(new_task(format!("{base}/big.bin")))
        .await
        .expect("add");
    wait_received(&m, t.id, 3 * MB).await;
    m.pause(t.id).await.expect("pause");
    let before = from_start.load(SeqCst);
    whole.store(1, SeqCst);
    m.start(t.id).await.expect("start");
    let done = wait_done(&m, t.id).await;
    assert_eq!(
        whole.load(SeqCst),
        0,
        "it was answered with the whole file once"
    );
    assert_eq!(
        from_start.load(SeqCst),
        before,
        "nothing from the start again"
    );
    assert!(std::fs::read(done.path.expect("path")).expect("read") == *data);
    m.close().await;
}

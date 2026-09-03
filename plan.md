# Task

Write a single Rust file [@epub.rs](file:///C:/gitrepos/rust/beryllium-core/src/epub.rs) that reads EPUB metadata (title, author, identifier,
language) from a `.epub` file accessed through OpenDAL, **without downloading
the whole file** — only the zip central directory plus the two small XML
entries an EPUB needs (`META-INF/container.xml` and the `.opf` package
document).

Target: this will later be cross-compiled to Android and called via BoltFFI
(a Rust↔Kotlin/Swift FFI generator). For now, just get a correct, working,
single-file `main.rs` that runs and prints the parsed metadata. Don't worry
about FFI export yet — plain `fn main()` is fine.

## Constraints

- **Single file.** Everything in one `main.rs` — cursor/reader glue, zip
  parsing, XML scraping, `main()`.
- **Streaming, not buffering.** Do not read the whole `.epub` into memory.
  Use rc-zip's incremental parsing so only the necessary byte ranges are
  fetched from OpenDAL.
- Use whichever OpenDAL backend suits testing locally (`services::Fs`
  pointed at a temp dir with a real `.epub` file is fine), but write the
  OpenDAL wiring so swapping to `services::Http` / `services::S3` later is
  just a different `Operator` construction — don't hardcode filesystem
  assumptions into the zip-reading logic itself.
- Prefer `opendal::blocking::Operator` (see "Async / tokio notes" below for
  why, and how to set it up correctly) so the whole file stays synchronous
  and simple.
- Minimal deps: `rc-zip-sync`, `opendal` (with whatever features are
  needed), `eyre` for errors. Don't pull in `quick-xml` or similar — do
  simple/naive string-based XML tag extraction (this is fine for `dc:title`,
  `dc:creator`, `dc:identifier`, `dc:language`, `full-path="..."` — EPUB OPF
  files are well-formed and these tags don't nest or have weird attributes
  in practice for this use case).

## Background knowledge you need

### rc-zip / rc-zip-sync

- `rc-zip` (crates.io: `rc-zip`) is a **sans-io** zip-parsing library — it
  has no I/O of its own, just parsers and state machines.
- `rc-zip-sync` (crates.io: `rc-zip-sync`) is the synchronous I/O wrapper
  around it, built on `std::io::Read`/`Seek`.
- The core trait you must implement to adapt any custom byte source is
  `rc_zip_sync::HasCursor`:

  ```rust
  pub trait HasCursor {
      type Cursor<'a>: std::io::Read + 'a
      where
          Self: 'a;

      fn cursor_at(&self, offset: u64) -> Self::Cursor<'_>;
  }
  ```

  This is a **synchronous, non-fallible** function — it cannot return a
  `Result` and cannot `.await` anything. It must return something that
  implements `Read` starting at the given byte offset. (This matters if
  your OpenDAL calls can fail — you'll need to `.expect()` or otherwise
  handle errors inside the `Read::read` implementation of your cursor type,
  not inside `cursor_at` itself, since the latter can't propagate errors.)

- Once you have a type implementing `HasCursor`, use
  `rc_zip_sync::ReadZipWithSize` to open it:

  ```rust
  use rc_zip_sync::{ArchiveHandle, ReadZipWithSize};

  let archive: ArchiveHandle<'_, YourHasCursorType> =
      your_value.read_zip_with_size(total_size_in_bytes)?;
  ```

  This drives rc-zip's `ArchiveFsm` state machine, which requests specific
  byte ranges (mostly near the end of the file — end-of-central-directory
  and central directory) via your `cursor_at` calls. This is what makes it
  "streaming" — it never asks for the whole file, only the ranges it
  actually needs to parse the archive structure.

- To find and read a specific entry by name:

  ```rust
  let entry = archive
      .by_name("META-INF/container.xml")
      .ok_or_else(|| eyre::eyre!("entry not found"))?;

  let mut contents = String::new();
  entry.reader().read_to_string(&mut contents)?;
  ```

  `entry.reader()` gives you a `Read` that decompresses the entry on the
  fly, again only pulling the bytes needed for that specific entry (its
  local header + compressed data), not the whole archive.

### OpenDAL

- OpenDAL's core `Operator` is async (`op.read(path).await`, etc.).
- `opendal::blocking::Operator` wraps that async operator and exposes
  synchronous methods (`op.read(path)`, `op.reader(path)`, `op.stat(path)`,
  all without `.await`). **Important:** this still runs a tokio runtime
  internally — it calls `.block_on(...)` under the hood on every call. It
  does NOT eliminate the tokio dependency; it just means *you* don't write
  `async`/`.await` yourself. If you need genuinely zero-tokio, blocking mode
  is not the way (that would require OpenDAL's `default-features = false`
  plus a custom `HttpTransport` + `Execute` impl, or bypassing OpenDAL
  entirely — out of scope for this task, just flagging it so you don't
  assume "blocking" means "no runtime").
- To construct a `blocking::Operator`, you need a tokio runtime context at
  construction time:

  ```rust
  use std::sync::OnceLock;

  static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

  fn runtime() -> &'static tokio::runtime::Runtime {
      RUNTIME.get_or_init(|| {
          tokio::runtime::Builder::new_current_thread()
              .enable_all()
              .build()
              .expect("failed to build tokio runtime")
      })
  }

  fn build_operator() -> eyre::Result<opendal::blocking::Operator> {
      let _guard = runtime().enter();
      let mut builder = opendal::services::Fs::default();
      builder.root("/tmp"); // adjust as needed
      let op = opendal::Operator::new(builder)?.finish();
      Ok(opendal::blocking::Operator::new(op)?)
  }
  ```

  Required Cargo features for this: `opendal` needs `services-fs` (or
  whichever backend) plus `blocking` (feature name may be
  `layers-blocking` or `internal-tokio-rt` depending on the exact OpenDAL
  version pinned — check `cargo add opendal --dry-run` or docs.rs feature
  list for the pinned version to confirm the right flag).

- `opendal::blocking::Operator::reader(path)` gives you a
  `opendal::blocking::Reader`. That type does NOT implement `std::io::Read`
  or `Seek` directly by default in all versions — check the actual method
  available (it may be `.read(range) -> Buffer` similar to the async
  `Reader`, or it may offer a `Read`/`Seek` adapter like `StdReader` — check
  docs.rs for the exact OpenDAL version being used, don't assume).
  Regardless of the exact shape, the goal is: wrap it so that
  `HasCursor::Cursor` does **real ranged reads** (i.e. calls something like
  `reader.read(offset..end)` under the hood) rather than reading from the
  start and discarding bytes to fake a seek — that's what makes this
  approach actually avoid downloading the whole file.

### EPUB structure (for the metadata parsing itself)

- An `.epub` file is a zip archive.
- `META-INF/container.xml` (always at that exact path) contains a
  `<rootfile full-path="..." .../>` element whose `full-path` attribute
  gives the path to the actual package document (the `.opf` file) inside
  the zip.
- The `.opf` file has a `<metadata>` section with Dublin Core elements:
  `<dc:title>`, `<dc:creator>`, `<dc:identifier>`, `<dc:language>` — extract
  the text content of each.

## Deliverable

One `main.rs` file, structured roughly as:

1. Tokio runtime bootstrap + `build_operator()` helper.
2. `HasCursor` impl wrapping the OpenDAL blocking reader with real ranged
   reads.
3. `read_epub_metadata(op, path) -> eyre::Result<EpubMeta>` using
   `rc-zip-sync` as described above.
4. Minimal string-based `extract_opf_path` and `parse_opf_metadata` helpers.
5. `fn main()` that builds an operator, calls `read_epub_metadata`, and
   prints the result with `{:#?}`.

Test it against a real `.epub` file (any public-domain one, e.g. from
Project Gutenberg) placed in a local directory read via `services::Fs`
before considering the task done.

# Third-party notices

This task repository contains no copied third-party source code. The task image
is built from the official `rust:1.85-bookworm` Docker image, which bundles the
following upstream components. They are used as tooling only and remain under
their own licenses.

| Component | License | Canonical license text |
| --- | --- | --- |
| Rust toolchain (rustc, cargo, rustfmt, clippy, std) | MIT OR Apache-2.0 | https://github.com/rust-lang/rust/blob/master/LICENSE-MIT and https://github.com/rust-lang/rust/blob/master/LICENSE-APACHE |
| Debian bookworm base userland | DFSG; individual packages under their own free licenses (e.g. glibc LGPL-2.1-or-later, gcc GPL-3.0-or-later with runtime exception) | https://www.debian.org/legal/licenses/ and `/usr/share/doc/*/copyright` inside the image |
| Python 3.11 (CPython) | PSF-2.0 | https://docs.python.org/3/license.html |
| Docker official `rust` image definition | MIT (Docker official images repository) | https://github.com/docker-library/rust |

Where the task image installs `rustfmt` and `clippy`, they come from the same
Rust toolchain and are covered by the same MIT OR Apache-2.0 license.

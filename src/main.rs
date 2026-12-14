//! postline binary entry point.
//!
//! All behavior lives in the library; `main` only forwards the
//! process arguments to [`postline::cli::run`] and exits with its
//! status code.

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    std::process::exit(postline::cli::run(&args));
}

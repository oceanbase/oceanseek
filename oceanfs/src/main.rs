use oceanfs::runtime;

fn main() {
    if let Err(err) = runtime::cli::run() {
        eprintln!("oceanfs: {}", err);
        std::process::exit(1);
    }
}

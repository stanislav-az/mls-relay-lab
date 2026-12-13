mod actor;
mod api;
mod relay;
mod run_directory;
mod scenario;
mod submission;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        None => scenario::run(),
        Some("--serve") if args.len() <= 1 => {
            let port = args
                .next()
                .map(|arg| arg.parse::<u16>())
                .transpose()?
                .unwrap_or(3000);
            Ok(api::serve(port)?)
        }
        _ => Err("usage: mls-relay-server [--serve [port]]".into()),
    }
}

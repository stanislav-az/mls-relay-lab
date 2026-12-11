mod actor;
mod relay;
mod run_directory;
mod scenario;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    scenario::run()
}

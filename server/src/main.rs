mod actor;
mod relay;
mod run_directory;
mod scenario;
mod submission;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    scenario::run()
}

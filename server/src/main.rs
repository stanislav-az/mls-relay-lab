mod actor;
mod relay;
mod scenario;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    scenario::run()
}

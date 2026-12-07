fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match fs_cli::run_cli_args(&args) {
        Ok(out) => {
            if !out.is_empty() {
                println!("{out}");
            }
        }
        Err((code, msg)) => {
            eprintln!("{msg}");
            std::process::exit(code);
        }
    }
}

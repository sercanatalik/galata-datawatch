//! **The example algo as a binary**: `quiet --algo <name> --markets <url>`
//! runs [`galata_algo::example::Quiet`] under whatever name it is given, so a
//! deployment can measure a runner, or prove its wiring, with no algo of the
//! owner's (`add-algo-runner`, task 7.5). It places nothing.

fn main() -> std::process::ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let name = args
        .iter()
        .position(|a| a == "--algo")
        .and_then(|k| args.get(k + 1).cloned())
        .unwrap_or_else(|| galata_algo::example::NAME.to_string());
    galata_algo::main(
        galata_algo::Registry::new()
            .register(&name, || Box::new(galata_algo::example::Quiet::default())),
    )
}

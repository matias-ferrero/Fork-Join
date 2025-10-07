mod forkjoin;
mod stats;

use crate::forkjoin::process_all_csvs_in_dir;
use rayon::ThreadPoolBuilder;
use std::env;
use std::time::Instant;

fn main() {
    // Lee la cantidad de threads desde el primer argumento (ej: cargo run -- 4)
    let args: Vec<String> = env::args().collect();
    let num_threads = if args.len() > 1 {
        args[1].parse().unwrap_or(4)
    } else {
        4
    };

    // Configura el pool global de Rayon (solo puede hacerse una vez)
    ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .build_global()
        .expect("No se pudo configurar el pool global de Rayon");

    let start = Instant::now();
    if let Err(e) = process_all_csvs_in_dir("data") {
        eprintln!("Error: {}", e);
    }
    let time = start.elapsed();
    println!("Tiempo total de ejecución: {:.2?}", time);
}

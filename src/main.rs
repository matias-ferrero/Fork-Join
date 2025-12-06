mod forkjoin;
mod stats;

use crate::forkjoin::process_single_file;
use rayon::ThreadPoolBuilder;
use std::env;
use std::time::Instant;

const FILEPATH_ARG: u8 = 1;
const NUM_THREADS_ARG: u8 = 2;
const DEFAULT_NUM_THREADS: usize = 4;

fn main() {
    // Lee la cantidad de threads desde el primer argumento (ej: cargo run -- data/dataset8.csv 4)
    let args: Vec<String> = env::args().collect();
    if args.len() != 3 {
        eprintln!("Comando de ejecución válido: cargo run -- [filepath] [num_threads]");
        return;
    }
    let filepath = &args[FILEPATH_ARG as usize];
    let num_threads = args[NUM_THREADS_ARG as usize]
        .parse()
        .unwrap_or(DEFAULT_NUM_THREADS);

    // Configura el pool global de Rayon
    ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .build_global()
        .expect("No se pudo configurar el pool global de Rayon");

    let start = Instant::now();

    process_single_file(filepath, num_threads);

    let time = start.elapsed();
    println!("Tiempo total de ejecución: {:.2?}", time);
}

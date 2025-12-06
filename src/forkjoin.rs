use crate::stats::GroupStats;

use csv::StringRecord;
use rayon::prelude::*;
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

const NEWLINE_BYTE: u8 = b'\n';

/// Acumula las estadísticas de una fila en un GroupStats.
///
/// # Argumentos
/// * `stats`: Una referencia mutable al acumulador GroupStats del thread.
/// * `row`: Una referencia al registro que se va a procesar.
fn accumulate_stats_by_group(all_stats: &mut HashMap<String, GroupStats>, row: &StringRecord) {
    let group_key = row.get(20).unwrap_or("SIN_GRUPO").trim().to_string();

    // 2. Obtener la entrada GroupStats para esta clave (insertar default si no existe)
    let stats = all_stats.entry(group_key).or_default();

    if let Some(service) = row.get(7) {
        if !service.trim().is_empty() && service != "-" {
            *stats.service_count.entry(service.to_string()).or_insert(0) += 1;
        }
    }
    // duration: índice 8
    if let Some(val) = row.get(8).and_then(|s| s.parse::<f64>().ok()) {
        stats.sum_duration += val;
    }
    // orig_bytes: índice 9
    if let Some(val) = row.get(9).and_then(|s| s.parse::<f64>().ok()) {
        stats.sum_orig_bytes += val;
    }
    // resp_bytes: índice 10
    if let Some(val) = row.get(10).and_then(|s| s.parse::<f64>().ok()) {
        stats.sum_resp_bytes += val;
    }
    // missed_bytes: índice 14
    if let Some(val) = row.get(14).and_then(|s| s.parse::<f64>().ok()) {
        stats.sum_missed_bytes += val;
    }
    // orig_ip_bytes: índice 17
    if let Some(val) = row.get(17).and_then(|s| s.parse::<f64>().ok()) {
        stats.sum_orig_ip_bytes += val;
    }
    // resp_pkts: índice 18
    if let Some(val) = row.get(18).and_then(|s| s.parse::<f64>().ok()) {
        stats.sum_resp_pkts += val;
    }
    // resp_ip_bytes: índice 19
    if let Some(val) = row.get(19).and_then(|s| s.parse::<f64>().ok()) {
        stats.sum_resp_ip_bytes += val;
    }
    stats.count += 1;
}

/// Busca la posición inicial y final de lectura del archivo para un thread
/// específico.
///
/// # Argumentos:
/// * `file`: El archivo abierto para lectura.
/// * `start`: El offset inicial desde donde comenzar a leer.
/// * `end`: El offset final hasta donde leer.
///
/// # Retorna: io::Take<File>
/// Un lector limitado al rango especificado dentro del archivo.
fn get_limited_reader(mut file: File, start: u64, end: u64) -> io::Take<File> {
    file.seek(SeekFrom::Start(start))
        .expect("Error al posicionar el archivo (seek) al offset de inicio.");

    let limit = end - start;
    file.take(limit)
}

/// Busca el siguiente byte de nueva línea (\n) a partir de un offset.
///
/// # Argumentos:
/// * `file`: El archivo abierto para lectura.
/// * `start_offset`: El offset inicial desde donde comenzar a buscar.
/// * `end_limit`: El límite máximo hasta donde buscar.
///
/// # Retorna: io::Result<u64>
/// La posición del siguiente byte de nueva línea o el límite máximo si no se encuentra.
fn find_next_newline(file: &mut File, start_offset: u64, end_limit: u64) -> io::Result<u64> {
    file.seek(SeekFrom::Start(start_offset))?;

    let mut reader = BufReader::new(file);
    let mut buffer = [0; 1024];
    let mut current_offset = start_offset;

    loop {
        let bytes_read = reader.read(&mut buffer)?;
        if bytes_read == 0 {
            return Ok(end_limit);
        }

        if let Some(pos) = buffer[..bytes_read].iter().position(|&b| b == NEWLINE_BYTE) {
            return Ok(current_offset + pos as u64 + 1);
        }

        current_offset += bytes_read as u64;

        if current_offset >= end_limit {
            return Ok(end_limit);
        }
    }
}

/// Aplica MapReduce a un archivo para calcular las estadísticas totales.
/// Divide cada archivo en fragmentos para procesamiento paralelo de cada
/// thread, y así evitar cargar todo el archivo en memoria.
///
/// # Argumentos:
/// * `path`: La ruta (`&Path`) al archivo CSV a procesar.
/// * `n_threads`: Número de hilos para procesamiento paralelo.
///
/// # Retorna: GroupStats
/// Las estadísticas totales calculadas a partir del archivo CSV.
fn process_csv_file(path: &Path, n_threads: usize) -> HashMap<String, GroupStats> {
    let file = File::open(path).expect("No se pudo abrir el archivo para mapeo.");
    let file_size = file.metadata().expect("No se pudo obtener metadata.").len();
    let chunk_size = file_size / n_threads as u64;

    let mut offsets = Vec::new();

    offsets.push(0);

    for i in 1..n_threads {
        let ideal_start = i as u64 * chunk_size;

        let mut temp_file = File::open(path).expect("Error reabriendo el archivo para mapeo");

        let adjusted_start = find_next_newline(&mut temp_file, ideal_start, file_size)
            .expect("Error buscando fin de línea");

        if adjusted_start < file_size {
            offsets.push(adjusted_start);
        }
    }

    let ranges: Vec<(u64, u64)> = offsets
        .iter()
        .enumerate()
        .map(|(i, &start)| {
            let end = if i + 1 < offsets.len() {
                offsets[i + 1]
            } else {
                file_size
            };
            (start, end)
        })
        .collect();

    let total_stats_map: HashMap<String, GroupStats> = ranges
        .into_par_iter()
        .map(|(start, end)| {
            let file = File::open(path).expect("Error abriendo archivo en thread.");

            let mut limited_reader = get_limited_reader(file, start, end);

            let mut acc: HashMap<String, GroupStats> = HashMap::new();

            let mut rdr = csv::ReaderBuilder::new()
                .has_headers(start == 0)
                .from_reader(&mut limited_reader);

            for record_result in rdr.records().flatten() {
                accumulate_stats_by_group(&mut acc, &record_result);
            }
            acc
        })
        .reduce(HashMap::new, |mut map1, map2| {
            for (group_key, stats2) in map2 {
                let stats1 = map1.entry(group_key).or_insert_with(GroupStats::default);

                stats1.sum_duration += stats2.sum_duration;
                stats1.sum_orig_bytes += stats2.sum_orig_bytes;
                stats1.sum_resp_bytes += stats2.sum_resp_bytes;
                stats1.sum_missed_bytes += stats2.sum_missed_bytes;
                stats1.sum_orig_ip_bytes += stats2.sum_orig_ip_bytes;
                stats1.sum_resp_pkts += stats2.sum_resp_pkts;
                stats1.sum_resp_ip_bytes += stats2.sum_resp_ip_bytes;
                stats1.count += stats2.count;

                for (service, count) in stats2.service_count {
                    *stats1.service_count.entry(service).or_insert(0) += count;
                }
            }
            map1
        });

    total_stats_map
}

/// Calcula los promedios finales e imprime por consola los resultados para un
/// grupo específico de estadísticas.
///
/// Si el grupo no contiene registros (count == 0), imprime una advertencia y
/// retorna.
///
/// El cálculo incluye la identificación del servicio más común y el promedio de
/// todas las métricas de bytes y tiempo.
///
/// # Argumentos
/// * `path`: La ruta al archivo CSV original para incluir en el reporte.
/// * `group`: La clave del grupo (columna 20, 'detailed-label') que se está reportando.
/// * `stats`: Las estadísticas acumuladas (`GroupStats`) para ese grupo.
fn print_report(path: &Path, dataset: &str, stats: &GroupStats, group: &str) {
    if stats.count == 0 {
        println!("Advertencia: Dataset {} vacío.", dataset);
        return;
    }

    let count_f64 = stats.count as f64;

    let most_common_service = stats
        .service_count
        .iter()
        .filter(|(k, _)| {
            let s = k.trim();
            !s.is_empty() && s != "-"
        })
        .max_by_key(|(_, v)| *v)
        .map(|(k, _)| k.as_str())
        .unwrap_or("(sin servicio)");

    let avg_duration = stats.sum_duration / count_f64;
    let avg_orig_bytes = stats.sum_orig_bytes / count_f64;
    let avg_resp_bytes = stats.sum_resp_bytes / count_f64;
    let avg_missed_bytes = stats.sum_missed_bytes / count_f64;
    let avg_orig_ip_bytes = stats.sum_orig_ip_bytes / count_f64;
    let avg_resp_pkts = stats.sum_resp_pkts / count_f64;
    let avg_resp_ip_bytes = stats.sum_resp_ip_bytes / count_f64;

    println!("Archivo: {}", path.display());
    println!("Grupo: {}", group);
    println!("  Filas procesadas: {}", stats.count);
    println!("  Servicio más común: {}", most_common_service);
    println!("  Promedio duration: {:.2}", avg_duration);
    println!("  Promedio orig_bytes: {:.2}", avg_orig_bytes);
    println!("  Promedio resp_bytes: {:.2}", avg_resp_bytes);
    println!("  Promedio missed_bytes: {:.2}", avg_missed_bytes);
    println!("  Promedio orig_ip_bytes: {:.2}", avg_orig_ip_bytes);
    println!("  Promedio resp_pkts: {:.2}", avg_resp_pkts);
    println!("  Promedio resp_ip_bytes: {:.2}", avg_resp_ip_bytes);
    println!("---------------------------------------------");
}

/// Procesa un archivo CSV en la ruta especificada.
///
/// # Argumentos
/// * `path`: La ruta (`&Path`) al archivo CSV a procesar.
/// * `n_threads`: Número de hilos para procesamiento paralelo.
pub fn process_single_file(filepath: &str, n_threads: usize) {
    let path = Path::new(filepath);
    if path.exists() {
        let total_stats_map = process_csv_file(path, n_threads);
        println!("\n--- Reporte Final del Archivo Completo ---\n");
        for (group_key, stats) in total_stats_map {
            print_report(path, &group_key, &stats, &group_key);
        }
    } else {
        eprintln!("Error: Archivo no encontrado en la ruta: {}", filepath);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_record(group: &str, service: &str, duration: &str, orig_bytes: &str) -> StringRecord {
        let record_vec = vec![
            "", "", "", "", "", "", "",         // Índices 0-6 se ignoran
            service,    // Índice 7 (Service)
            duration,   // Índice 8 (Duration)
            orig_bytes, // Índice 9 (Orig_Bytes)
            "100",      // Índice 10 (Resp_Bytes)
            "", "", "",   // Índices 11-13
            "10", // Índice 14 (Missed_Bytes)
            "", "",    // Índices 15-16
            "50",  // Índice 17 (Orig_IP_Bytes)
            "2",   // Índice 18 (Resp_Pkts)
            "150", // Índice 19 (Resp_IP_Bytes)
            group, // Índice 20 (Clave de grupo)
        ];
        StringRecord::from(record_vec)
    }

    #[test]
    fn test_accumulate_stats_by_group() {
        let record1 = create_record("GrupoA", "http", "10.0", "500.0");
        let record2 = create_record("GrupoB", "dns", "5.0", "100.0");
        let record3 = create_record("GrupoA", "http", "2.0", "400.0");

        let mut stats_map = HashMap::new();

        accumulate_stats_by_group(&mut stats_map, &record1);
        accumulate_stats_by_group(&mut stats_map, &record2);
        accumulate_stats_by_group(&mut stats_map, &record3);

        assert_eq!(
            stats_map.len(),
            2,
            "Se deben haber creado dos grupos (GrupoA y GrupoB)."
        );

        let stats_a = stats_map.get("GrupoA").expect("Debe existir GrupoA.");
        assert_eq!(stats_a.count, 2, "GrupoA debe tener 2 filas.");
        assert_eq!(
            stats_a.sum_duration, 12.0,
            "Suma duración GrupoA: 10.0 + 2.0 = 12.0."
        );
        assert_eq!(
            stats_a.sum_orig_bytes, 900.0,
            "Suma bytes GrupoA: 500.0 + 400.0 = 900.0."
        );
        assert_eq!(
            *stats_a.service_count.get("http").unwrap(),
            2,
            "Servicio HTTP en GrupoA aparece 2 veces."
        );

        let stats_b = stats_map.get("GrupoB").expect("Debe existir GrupoB.");
        assert_eq!(stats_b.count, 1, "GrupoB debe tener 1 fila.");
        assert_eq!(stats_b.sum_duration, 5.0, "Suma duración GrupoB: 5.0.");
        assert_eq!(stats_b.sum_orig_bytes, 100.0, "Suma bytes GrupoB: 100.0.");
        assert_eq!(
            *stats_b.service_count.get("dns").unwrap(),
            1,
            "Servicio DNS en GrupoB aparece 1 vez."
        );
    }

    #[test]
    fn test_accumulate_stats_by_group_ignores_invalid_fields() {
        let group_key = "GrupoTest";

        let record1 = create_record(group_key, "ssh", "5.0", "200.0");
        let record2 = create_record(group_key, "http", "duracion_invalida", "50.0");
        let record3 = create_record(group_key, "-", "1.0", "10.0");
        let record4 = create_record(group_key, "ftp", "2.0", "");
        let record5 = create_record(group_key, "", "3.0", "30.0");

        let mut stats_map = HashMap::new();

        accumulate_stats_by_group(&mut stats_map, &record1);
        accumulate_stats_by_group(&mut stats_map, &record2);
        accumulate_stats_by_group(&mut stats_map, &record3);
        accumulate_stats_by_group(&mut stats_map, &record4);
        accumulate_stats_by_group(&mut stats_map, &record5);

        let stats = stats_map
            .get(group_key)
            .expect("Debe existir el grupo de prueba.");

        assert_eq!(
            stats.count, 5,
            "Se cuentan 5 filas sin importar si los datos son inválidos."
        );
        assert_eq!(
            stats.sum_duration, 11.0,
            "Suma de duración: 5.0 + 0.0 + 1.0 + 2.0 + 3.0 = 11.0."
        );
        assert_eq!(
            stats.sum_orig_bytes, 290.0,
            "Suma de bytes: 200.0 + 50.0 + 10.0 + 0.0 + 30.0 = 290.0."
        );

        assert!(
            !stats.service_count.contains_key("-"),
            "Se ingoran los servicios '-'."
        );
        assert!(
            !stats.service_count.contains_key(""),
            "Se ignoran los servicios vacíos."
        );
        assert_eq!(
            stats.service_count.len(),
            3,
            "Solo se cuentan los 3 tipos de servicio existentes (ssh, http y ftp)."
        );
    }
}

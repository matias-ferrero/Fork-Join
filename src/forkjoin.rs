use crate::stats::GroupStats;
use csv::ReaderBuilder;
use csv::StringRecord;
use rayon::prelude::*;
use std::collections::HashMap;
use std::error::Error;
use std::fs::{self, File};
use std::path::Path;

/// Calcula las estadísticas (suma total de métricas y conteo de servicios)
/// para un conjunto de registros de un grupo.
///
/// # Argumentos
/// * `rows`: Un slice de referencias a los registros (`&StringRecord`) que
///   pertenecen al mismo grupo (misma clave de agrupación).
///
/// # Retorno
/// Retorna una instancia de `GroupStats` con las sumas y conteos acumulados.
pub fn calculate_stats(rows: &[&StringRecord]) -> GroupStats {
    let mut stats = GroupStats {
        service_count: HashMap::new(),
        sum_duration: 0.0,
        sum_orig_bytes: 0.0,
        sum_resp_bytes: 0.0,
        sum_missed_bytes: 0.0,
        sum_orig_ip_bytes: 0.0,
        sum_resp_pkts: 0.0,
        sum_resp_ip_bytes: 0.0,
        count: 0,
    };

    for row in rows {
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

    stats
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
pub fn print_group_report(path: &Path, group: &str, stats: &GroupStats) {
    if stats.count == 0 {
        println!("Advertencia: Grupo '{}' vacío.", group);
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

/// Procesa un archivo CSV individual: lee, agrupa y calcula estadísticas en
/// paralelo.
///
/// # Argumentos
/// * `path`: La ruta (`&Path`) al archivo CSV a procesar.
pub fn process_csv_file(path: &Path) {
    println!("Procesando archivo: {}", path.display());
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("No se pudo abrir {}: {}", path.display(), e);
            return;
        }
    };
    let mut rdr = ReaderBuilder::new().has_headers(true).from_reader(file);
    let records: Vec<csv::StringRecord> = match rdr.records().collect::<Result<_, _>>() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("No se pudieron leer registros de {}: {}", path.display(), e);
            return;
        }
    };

    // Agrupar por columna "tunnel_parents label detailed-label" (columna 21 -> índice 20)
    let mut groups: HashMap<String, Vec<&csv::StringRecord>> = HashMap::new();
    for record in &records {
        if let Some(grp_key) = record.get(20) {
            groups.entry(grp_key.to_string()).or_default().push(record);
        }
    }

    groups.par_iter().for_each(|(group, rows)| {
        let stats = calculate_stats(rows);
        print_group_report(path, group, &stats);
    });
}

/// Localiza todos los archivos CSV en el directorio data y los procesa de
/// forma paralela utilizando Rayon.
///
/// # Argumentos
/// * `dir`: Una cadena de texto (`&str`) que representa la ruta al directorio
///   de entrada.
///
/// # Retorno
/// Retorna `Ok(())` si el procesamiento se completó sin errores, o
/// `Box<dyn Error>` si ocurrió un error de I/O en la lectura inicial del
/// directorio.
pub fn process_all_csvs_in_dir(dir: &str) -> Result<(), Box<dyn Error>> {
    let csv_files: Vec<_> = fs::read_dir(dir)?
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let path = entry.path();
            if path.extension().map(|ext| ext == "csv").unwrap_or(false) {
                Some(path)
            } else {
                None
            }
        })
        .collect();

    csv_files.par_iter().for_each(|path| {
        process_csv_file(path);
    });

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use csv::StringRecord;

    fn create_record(service: &str, duration: &str, orig_bytes: &str) -> StringRecord {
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
            "",    // Índice 20 (Clave de grupo)
        ];
        StringRecord::from(record_vec)
    }

    #[test]
    fn test_calculate_stats_sumas_simples() {
        let record1 = create_record("http", "10.0", "500.0");
        let record2 = create_record("dns", "5.0", "100.0");
        let record3 = create_record("http", "2.0", "400.0");
        let rows: Vec<&StringRecord> = vec![&record1, &record2, &record3];

        let stats = calculate_stats(&rows);

        assert_eq!(stats.count, 3, "Se cuentan 3 filas.");
        assert_eq!(
            stats.sum_duration, 17.0,
            "La suma de duración es 10.0 + 5.0 + 2.0 = 17.0."
        );
        assert_eq!(
            stats.sum_orig_bytes, 1000.0,
            "La suma de bytes es 500.0 + 100.0 + 400.0 = 1000.0."
        );

        assert_eq!(
            *stats.service_count.get("http").unwrap(),
            2,
            "El servicio HTTP aparece 2 veces."
        );

        assert_eq!(
            *stats.service_count.get("dns").unwrap(),
            1,
            "El servicio DNS aparece 1 vez."
        );
    }

    #[test]
    fn test_calculate_stats_ignora_invalidos_y_vacios() {
        let record1 = create_record("ssh", "5.0", "200.0");
        let record2 = create_record("http", "duracion_invalida", "50.0");
        let record3 = create_record("-", "1.0", "10.0");
        let record4 = create_record("ftp", "2.0", "");
        let record5 = create_record("", "3.0", "30.0");
        let rows: Vec<&StringRecord> = vec![&record1, &record2, &record3, &record4, &record5];

        let stats = calculate_stats(&rows);

        assert_eq!(
            stats.count, 5,
            "Se cuentan 5 filas sin importar si los datos son inválidos."
        );

        assert_eq!(
            stats.sum_duration, 11.0,
            "Suma de duración: 5.0 + 0.0 + 1.0 + 2.0 + 3.0 = 11.0.\n
            La suma se calcula bien a pesar de tener una duración inválida"
        );

        assert_eq!(
            stats.sum_orig_bytes, 290.0,
            "Suma de bytes: 200.0 + 50.0 + 10.0 + 0.0 + 30.0 = 290.0.\n
            La suma se calcula bien a pesar de tener una fila de bytes vacíos"
        );

        assert!(
            !stats.service_count.contains_key("-"),
            "Se ingoran los servicios '-'"
        );

        assert!(
            !stats.service_count.contains_key(""),
            "Se ignoran los servicios vacíos"
        );

        assert_eq!(
            stats.service_count.len(),
            3,
            "Solo se cuentan los 3 tipos de servicio existentes (ssh, http y ftp).\n
            Los servicios vacíos o nulos se ignoran"
        );
    }
}

use std::collections::HashMap;

/// Representa las estadísticas acumuladas para un grupo específico de registros
#[derive(Debug, Default)]
pub struct GroupStats {
    pub service_count: HashMap<String, usize>,
    pub sum_duration: f64,
    pub sum_orig_bytes: f64,
    pub sum_resp_bytes: f64,
    pub sum_missed_bytes: f64,
    pub sum_orig_ip_bytes: f64,
    pub sum_resp_pkts: f64,
    pub sum_resp_ip_bytes: f64,
    pub count: usize,
}

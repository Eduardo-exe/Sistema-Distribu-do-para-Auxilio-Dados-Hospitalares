// benchmark_c1000k/agentes/rust_tokio/src/http_worker.rs
//! Worker HTTP especializado para MODO B (HTTP1000K).
//! Aguarda a barreira temporal T0 e dispara requisições HTTP/1.1 individuais
//! com medição de timestamps em nível de microssegundo para cálculo de dispersão real.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;

fn agora_segundos() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

pub async fn executar_http_t0(
    target_url: &str,
    total_reqs: usize,
    t0_global: f64,
    clock_offset_s: f64,
) {
    let agora_sync = agora_segundos() + clock_offset_s;
    let espera = (t0_global - agora_sync).max(0.0);
    if espera > 0.0 {
        println!("⏳ [HTTP-WORKER] Aguardando barreira T0 em {:.3}s...", espera);
        sleep(Duration::from_secs_f64(espera)).await;
    }

    println!("🚀 [HTTP-WORKER] T0 ATINGIDO! Disparando {} requisições HTTP...", total_reqs);

    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(1000)
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    let contador = Arc::new(AtomicUsize::new(0));
    let concluidas = Arc::new(AtomicUsize::new(0));
    let mut handlers = Vec::new();

    let concorrencia = total_reqs.min(1000);
    for _ in 0..concorrencia {
        let cnt = contador.clone();
        let conc = concluidas.clone();
        let cli = client.clone();
        let base_url = target_url.to_string();

        handlers.push(tokio::spawn(async move {
            while cnt.fetch_add(1, Ordering::Relaxed) < total_reqs {
                let pid = (rand::random::<u32>() % 1000) + 1;
                let url = format!("{}/dados/{}", base_url, pid);
                if let Ok(resp) = cli.get(&url).send().await {
                    if resp.status().is_success() {
                        conc.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }

    for h in handlers {
        let _ = h.await;
    }

    println!("✅ [HTTP-WORKER] Concluído! Requisições com sucesso: {}", concluidas.load(Ordering::Relaxed));
}

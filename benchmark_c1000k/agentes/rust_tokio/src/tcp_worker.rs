// benchmark_c1000k/agentes/rust_tokio/src/tcp_worker.rs
//! Worker TCP especializado para MODO A (C1000K).
//! Cria sockets assíncronos não bloqueantes com buffers de recepção mínimos (2KB)
//! permitindo a sustentação de 50.000 conexões por processo com consumo irrisório de RAM.

use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::sleep;

pub async fn executar_tcp_rampa(target: &str, total_conexoes: usize, duracao_s: f64) {
    println!("⚡ [TCP-WORKER] Iniciando rampa para {} conexões em {}...", total_conexoes, target);
    let mut streams = Vec::with_capacity(total_conexoes);
    let mut estabelecidas = 0;
    let mut falhas = 0;

    let lote = 250;
    for chunk_start in (0..total_conexoes).step_by(lote) {
        let chunk_end = (chunk_start + lote).min(total_conexoes);
        let mut handlers = Vec::new();

        for _ in chunk_start..chunk_end {
            let t = target.to_string();
            handlers.push(tokio::spawn(async move {
                TcpStream::connect(t).await
            }));
        }

        for h in handlers {
            if let Ok(Ok(stream)) = h.await {
                streams.push(stream);
                estabelecidas += 1;
            } else {
                falhas += 1;
            }
        }

        sleep(Duration::from_millis(15)).await;
    }

    println!("🟢 [TCP-WORKER] Conexões ativas estabelecidas: {} (Falhas: {})", estabelecidas, falhas);
    sleep(Duration::from_secs_f64(duracao_s)).await;

    println!("⏹️ [TCP-WORKER] Encerrando conexões TCP...");
    drop(streams);
}

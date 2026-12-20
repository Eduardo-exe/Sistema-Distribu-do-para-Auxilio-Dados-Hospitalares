// benchmark_c1000k/agentes/rust_tokio/src/main.rs
//! Agente Distribuído de Altíssima Densidade em Rust + Tokio para C1000K.
//! Projetado para consumir menos de 20 MB de RAM para 50.000 conexões TCP simultâneas.

mod tcp_worker;
mod http_worker;

use clap::Parser;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, Duration};
use uuid::Uuid;

#[derive(Parser, Debug)]
#[command(author, version, about = "Agente Distribuído C1000K em Rust + Tokio")]
struct Args {
    #[arg(short, long, default_value = "http://localhost:8900")]
    coordenador: String,

    #[arg(short, long, default_value = "")]
    id: String,

    #[arg(long, default_value = "127.0.0.1")]
    ip: String,

    #[arg(short, long, default_value_t = 50000)]
    capacidade: usize,

    #[arg(short, long, default_value = "127.0.0.1:8000")]
    target: String,
}

#[derive(Serialize)]
struct RegistroPayload {
    agente_id: String,
    ip_origem: String,
    capacidade_max_conns: usize,
    linguagem: String,
    versao: String,
}

#[derive(Serialize)]
struct HeartbeatPayload {
    agente_id: String,
    t_client_send: f64,
    clock_offset_ms: f64,
    rtt_ms: f64,
}

#[derive(Deserialize)]
struct HeartbeatResponse {
    status: String,
    t_server_recv: f64,
    t_server_send: f64,
    status_teste: String,
    t0_planejado: f64,
}

fn agora_segundos() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let agente_id = if args.id.is_empty() {
        format!("rust-{}", &Uuid::new_v4().to_string()[..6])
    } else {
        args.id
    };

    println!("============================================================");
    println!("🦀 AGENTE RUST + TOKIO C1000K — SISTEMA DISTRIBUÍDO HOSPITALAR");
    println!("============================================================");
    println!("ID:          {}", agente_id);
    println!("IP Origem:   {}", args.ip);
    println!("Capacidade:  {} conexões", args.capacidade);
    println!("Coordenador: {}", args.coordenador);
    println!("Target LB:   {}", args.target);
    println!("============================================================");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;

    // 1. Registro no Coordenador
    let reg = RegistroPayload {
        agente_id: agente_id.clone(),
        ip_origem: args.ip.clone(),
        capacidade_max_conns: args.capacidade,
        linguagem: "rust".to_string(),
        versao: "1.0.0".to_string(),
    };

    loop {
        match client
            .post(format!("{}/api/agentes/registrar", args.coordenador))
            .json(&reg)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                println!("[{}] Registrado com sucesso no Coordenador!", agente_id);
                break;
            }
            Ok(resp) => {
                eprintln!("[{}] Falha ao registrar (HTTP {}). Tentando novamente...", agente_id, resp.status());
            }
            Err(e) => {
                eprintln!("[{}] Falha de conexão com Coordenador: {}. Tentando novamente...", agente_id, e);
            }
        }
        sleep(Duration::from_secs(2)).await;
    }

    // 2. Loop de Heartbeat e Sincronização de Relógio
    let mut clock_offset_s = 0.0;
    let mut rtt_ms = 0.0;

    loop {
        let t0 = agora_segundos();
        let hb = HeartbeatPayload {
            agente_id: agente_id.clone(),
            t_client_send: t0,
            clock_offset_ms: clock_offset_s * 1000.0,
            rtt_ms,
        };

        if let Ok(resp) = client
            .post(format!("{}/api/agentes/heartbeat", args.coordenador))
            .json(&hb)
            .send()
            .await
        {
            let t3 = agora_segundos();
            if let Ok(data) = resp.json::<HeartbeatResponse>().await {
                let t1 = data.t_server_recv;
                let t2 = data.t_server_send;
                let rtt = (t3 - t0) - (t2 - t1);
                rtt_ms = (rtt.max(0.001) * 1000.0 * 100.0).round() / 100.0;
                clock_offset_s = ((t1 - t0) + (t2 - t3)) / 2.0;

                // Se houver teste em execução com T0 programado
                if data.status_teste == "executando" && data.t0_planejado > 0.0 {
                    println!("[{}] Comando recebido! T0={:.3}", agente_id, data.t0_planejado);
                    // Dispara rotina de alta performance
                    tcp_worker::executar_tcp_rampa(&args.target, 5000, 15.0).await;
                }
            }
        }

        sleep(Duration::from_secs(1)).await;
    }
}

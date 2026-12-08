//! Zero-dependency gang fixture for NSaaS Milestone 3.
//!
//! Reads its rank topology from the environment rendered by the `days`
//! adapter (`NSAAS_RANK`, `NSAAS_WORLD_SIZE`, `NSAAS_LISTEN_ADDR`,
//! `NSAAS_PEERS_JSON`) and, for `world_size > 1`, performs a real TCP
//! handshake + bulk transfer between rank 0 and rank 1 on the fabric IP.
//!
//! Modes:
//!   normal  transfer `--mb` MiB and write metrics.json (default)
//!   abort   rank `--fail-rank` sleeps `--fail-after` seconds then exits 3
//!   sleep   every rank sleeps `--sleep` seconds (node-failure injection)

use std::env;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process;
use std::thread;
use std::time::{Duration, Instant};

const CHUNK: usize = 1 << 20;


struct Config {
    mode: String,
    mb: usize,
    fail_after: u64,
    fail_rank: u32,
    sleep_secs: u64,
    rank: u32,
    world: u32,
    listen: String,
}

fn parse_args() -> Config {
    let mut cfg = Config {
        mode: "normal".to_string(),
        mb: 64,
        fail_after: 3,
        fail_rank: 1,
        sleep_secs: 120,
        rank: env_u32("NSAAS_RANK", 0),
        world: env_u32("NSAAS_WORLD_SIZE", 1),
        listen: env::var("NSAAS_LISTEN_ADDR").unwrap_or_else(|_| "127.0.0.1:0".to_string()),
    };
    let args: Vec<String> = env::args().collect();
    let mut i = 1;
    while i < args.len() {
        let key = args[i].as_str();
        let value = args.get(i + 1).cloned().unwrap_or_default();
        match key {
            "--mode" => cfg.mode = value.clone(),
            "--mb" => cfg.mb = value.parse().unwrap_or(64),
            "--fail-after" => cfg.fail_after = value.parse().unwrap_or(3),
            "--fail-rank" => cfg.fail_rank = value.parse().unwrap_or(1),
            "--sleep" => cfg.sleep_secs = value.parse().unwrap_or(120),
            _ => {}
        }
        i += 2;
    }
    cfg
}

fn env_u32(key: &str, default: u32) -> u32 {
    env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn main() {
    let cfg = parse_args();
    println!(
        "[gang_sim] mode={} rank={} world={} listen={}",
        cfg.mode, cfg.rank, cfg.world, cfg.listen
    );

    match cfg.mode.as_str() {
        "abort" => run_abort(&cfg),
        "sleep" => run_sleep(&cfg),
        _ => run_normal(&cfg),
    }
}

fn run_abort(cfg: &Config) -> ! {
    if cfg.rank == cfg.fail_rank {
        println!("[gang_sim] rank {} will fail in {}s", cfg.rank, cfg.fail_after);
        thread::sleep(Duration::from_secs(cfg.fail_after));
        eprintln!("[gang_sim] rank {} exiting with code 3 (injected failure)", cfg.rank);
        process::exit(3);
    }
    println!("[gang_sim] rank {} sleeping 60s waiting to be aborted", cfg.rank);
    thread::sleep(Duration::from_secs(60));
    process::exit(0);
}

fn run_sleep(cfg: &Config) -> ! {
    println!("[gang_sim] rank {} sleeping {}s", cfg.rank, cfg.sleep_secs);
    thread::sleep(Duration::from_secs(cfg.sleep_secs));
    process::exit(0);
}

fn run_normal(cfg: &Config) {
    if cfg.world <= 1 {
        single_node(cfg);
        return;
    }

    let bytes = (cfg.mb * CHUNK) as u64;
    let peer;

    if cfg.rank == 0 {
        let listener = TcpListener::bind(&cfg.listen).unwrap_or_else(|err| {
            eprintln!("[gang_sim] bind {} failed: {}", cfg.listen, err);
            process::exit(2)
        });
        println!("[gang_sim] rank 0 listening on {}", cfg.listen);
        let (mut stream, addr) = listener.accept().expect("accept failed");
        peer = addr.to_string();
        let started = Instant::now();
        stream.set_nodelay(true).ok();
        let mut buf = vec![0u8; CHUNK];
        let mut received = 0u64;
        while received < bytes {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => received += n as u64,
                Err(err) => {
                    eprintln!("[gang_sim] read error: {}", err);
                    process::exit(4)
                }
            }
        }
        let _ = stream.write_all(b"ACK");
        let elapsed = started.elapsed().as_secs_f64();
        write_metrics(cfg, received, elapsed, &peer, "receiver");
    } else {
        let connect_to = env::var("NSAAS_CONNECT_ADDR").unwrap_or_else(|_| cfg.listen.clone());
        let mut stream = connect_with_retry(&connect_to);
        peer = stream.peer_addr().map(|a| a.to_string()).unwrap_or_default();
        let started = Instant::now();
        println!("[gang_sim] rank {} connected to {}", cfg.rank, peer);
        stream.set_nodelay(true).ok();
        let payload = vec![7u8; CHUNK];
        let mut sent = 0u64;
        while sent < bytes {
            stream.write_all(&payload).expect("write failed");
            sent += CHUNK as u64;
        }
        stream.flush().ok();
        let mut ack = [0u8; 3];
        let _ = stream.read(&mut ack);
        let elapsed = started.elapsed().as_secs_f64();
        write_metrics(cfg, sent, elapsed, &peer, "sender");
    }
}

fn connect_with_retry(addr: &str) -> TcpStream {
    for attempt in 0..60 {
        match TcpStream::connect(addr) {
            Ok(stream) => return stream,
            Err(err) => {
                if attempt == 59 {
                    eprintln!("[gang_sim] connect {} failed after retries: {}", addr, err);
                    process::exit(5);
                }
                thread::sleep(Duration::from_millis(500));
            }
        }
    }
    unreachable!()
}

fn single_node(cfg: &Config) {
    let started = Instant::now();
    let mut sum: u64 = 0;
    for i in 0..20_000_000u64 {
        sum = sum.wrapping_add(i % 97);
    }
    let elapsed = started.elapsed().as_secs_f64();
    write_metrics(cfg, sum, elapsed, "local", "single");
}

fn write_metrics(cfg: &Config, bytes: u64, elapsed: f64, peer: &str, role: &str) {
    let mbps = if elapsed > 0.0 {
        (bytes as f64 / (1024.0 * 1024.0)) / elapsed
    } else {
        0.0
    };
    let body = format!(
        "{{\n  \"mode\": \"{}\",\n  \"role\": \"{}\",\n  \"rank\": {},\n  \"world_size\": {},\n  \"listen\": \"{}\",\n  \"peer\": \"{}\",\n  \"bytes\": {},\n  \"duration_sec\": {:.6},\n  \"mbps\": {:.3}\n}}\n",
        cfg.mode, role, cfg.rank, cfg.world, cfg.listen, peer, bytes, elapsed, mbps
    );
    fs::write("metrics.json", &body).expect("write metrics.json");
    println!("[gang_sim] rank {} transferred {} bytes in {:.3}s ({:.1} MiB/s)", cfg.rank, bytes, elapsed, mbps);
    println!("mbps = {:.3}", mbps);
    println!("bytes = {}", bytes);
}



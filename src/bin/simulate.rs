use serde::Serialize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use reqwest::Client;
use rand::Rng;

#[derive(Serialize)]
struct EnqueueRequest {
    id: String,
    skill: u32,
}

#[tokio::main]
async fn main() {
    let client = Client::new();
    let num_players = 20_000;
    let concurrency = 200;
    
    println!("==================================================");
    println!("        CONCURRENT RUST LOAD SIMULATION           ");
    println!("==================================================");
    println!("Injecting {} players with concurrency = {}...", num_players, concurrency);
    
    let counter = Arc::new(AtomicUsize::new(0));
    let start = std::time::Instant::now();
    
    let mut handles = vec![];
    
    for _ in 0..concurrency {
        let client = client.clone();
        let counter = counter.clone();
        let handle = tokio::spawn(async move {
            loop {
                let current = counter.fetch_add(1, Ordering::Relaxed);
                if current >= num_players {
                    break;
                }
                
                let skill = rand::thread_rng().gen_range(0..5000);
                let id = format!("player_{}", current);
                
                let req = EnqueueRequest { id, skill };
                
                let _ = client.post("http://localhost:3000/enqueue")
                    .json(&req)
                    .send()
                    .await;
            }
        });
        handles.push(handle);
    }
    
    for handle in handles {
        let _ = handle.await;
    }
    
    let elapsed = start.elapsed();
    println!("--------------------------------------------------");
    println!("Successfully injected {} players in {:?}", num_players, elapsed);
    println!("Throughput: {:.1} requests/sec", (num_players as f64) / elapsed.as_secs_f64());
    println!("--------------------------------------------------");
    println!("Monitoring health metrics (Press Ctrl+C to stop)...");
    
    // Monitor health loop
    loop {
        match client.get("http://localhost:3000/health").send().await {
            Ok(resp) => {
                if let Ok(text) = resp.text().await {
                    println!("Health Snapshot: {}", text);
                }
            }
            Err(e) => {
                println!("Error fetching health metrics: {}", e);
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

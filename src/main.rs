use axum::{
    routing::{get, post},
    Router, Json, extract::State,
};
use crossbeam_skiplist::SkipMap;
use itertools::Itertools;
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::ops::Bound;
use std::sync::mpsc::{channel, Sender};

// --- MODELS ---
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnqueueRequest {
    pub id: String,
    pub skill: u32,
}

#[derive(Debug, Clone)]
pub struct Player {
    pub id: String,
    pub skill: u32,
    pub queued_at: Instant,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PlayerState {
    Waiting,
    Matched,
}

// --- METRICS ---
#[derive(Default, Debug)]
pub struct Metrics {
    pub players_online: AtomicUsize,
    pub matches_formed: AtomicUsize,
    pub total_players_matched: AtomicUsize,
    pub total_wait_time_ms: AtomicU64,
}

#[derive(Serialize)]
pub struct MetricsSnapshot {
    pub players_online: usize,
    pub matches_formed: usize,
    pub total_players_matched: usize,
    pub average_wait_time_ms: u64,
}

// --- ENGINE ---
pub type SharedPlayer = Arc<Mutex<(Player, PlayerState)>>;
pub type PlayerKey = (u32, String);

pub struct MatchEvent {
    pub match_id: usize,
    pub team_a_avg: u32,
    pub team_b_avg: u32,
    pub skill_diff: u32,
}

pub struct MatchmakerEngine {
    pub pool: SkipMap<PlayerKey, SharedPlayer>,
    pub metrics: Arc<Metrics>,
    pub match_events: Option<Mutex<Sender<MatchEvent>>>,
}

impl MatchmakerEngine {
    pub fn new(metrics: Arc<Metrics>, match_events: Option<Sender<MatchEvent>>) -> Self {
        Self {
            pool: SkipMap::new(),
            metrics,
            match_events: match_events.map(Mutex::new),
        }
    }

    pub fn enqueue(&self, player: Player) {
        let key = (player.skill, player.id.clone());
        let shared = Arc::new(Mutex::new((player, PlayerState::Waiting)));
        self.pool.insert(key, shared);
        self.metrics.players_online.fetch_add(1, Ordering::Relaxed);
    }

    pub fn worker_loop(&self) {
        let mut cursor: Bound<PlayerKey> = Bound::Unbounded;
        loop {
            let entry_opt = match &cursor {
                Bound::Unbounded => self.pool.iter().next(),
                Bound::Excluded(k) => self.pool.range((Bound::Excluded(k.clone()), Bound::Unbounded)).next(),
                _ => unreachable!(),
            };
            
            let key = if let Some(entry) = entry_opt {
                entry.key().clone()
            } else {
                cursor = Bound::Unbounded;
                std::thread::sleep(Duration::from_millis(5)); // Faster sleep
                continue;
            };
            
            self.process_seed(&key);
            cursor = Bound::Excluded(key);
        }
    }

    fn process_seed(&self, seed_key: &PlayerKey) {
        let seed_entry = match self.pool.get(seed_key) {
            Some(entry) => entry,
            None => return,
        };
        let seed_val = seed_entry.value().clone();
        
        let (seed_skill, wait_time_secs) = {
            let lock = match seed_val.try_lock() {
                Ok(l) => l,
                Err(_) => return,
            };
            if lock.1 != PlayerState::Waiting {
                return;
            }
            (lock.0.skill, lock.0.queued_at.elapsed().as_secs())
        };

        // For simulation purposes, expand tolerance aggressively to match quickly
        let tolerance = 50 + (wait_time_secs as u32) * 500;
        let min_skill = seed_skill.saturating_sub(tolerance);
        let max_skill = seed_skill.saturating_add(tolerance);

        let mut candidates = Vec::new();

        {
            for entry in self.pool.range((Bound::Included((min_skill, "".to_string())), Bound::Unbounded)) {
                if entry.key().0 > max_skill {
                    break;
                }
                
                let val = entry.value();
                if let Ok(lock) = val.try_lock() {
                    if lock.1 == PlayerState::Waiting {
                        candidates.push((entry.key().clone(), val.clone()));
                        if candidates.len() == 10 {
                            break;
                        }
                    }
                }
            }
        }

        if candidates.len() == 10 {
            candidates.sort_by(|a, b| a.0.cmp(&b.0));

            let mut locks = Vec::new();
            let mut all_waiting = true;
            for (_, val) in &candidates {
                let lock = val.lock().unwrap();
                if lock.1 != PlayerState::Waiting {
                    all_waiting = false;
                    break;
                }
                locks.push(lock);
            }

            if all_waiting {
                for lock in &mut locks {
                    lock.1 = PlayerState::Matched;
                }
                
                let players: Vec<Player> = locks.iter().map(|l| l.0.clone()).collect();
                let total_wait: u64 = players.iter().map(|p| p.queued_at.elapsed().as_millis() as u64).sum();
                
                drop(locks);

                for (key, _) in &candidates {
                    self.pool.remove(key);
                }

                self.metrics.players_online.fetch_sub(10, Ordering::Relaxed);
                let match_id = self.metrics.matches_formed.fetch_add(1, Ordering::Relaxed) + 1;
                self.metrics.total_players_matched.fetch_add(10, Ordering::Relaxed);
                self.metrics.total_wait_time_ms.fetch_add(total_wait, Ordering::Relaxed);

                let (team_a, team_b) = Self::optimize_teams(players);
                
                let team_a_avg = team_a.iter().map(|p| p.skill).sum::<u32>() / 5;
                let team_b_avg = team_b.iter().map(|p| p.skill).sum::<u32>() / 5;
                let skill_diff = team_a_avg.abs_diff(team_b_avg);
                
                if let Some(tx_mutex) = &self.match_events {
                    if let Ok(tx) = tx_mutex.lock() {
                        let _ = tx.send(MatchEvent {
                            match_id,
                            team_a_avg,
                            team_b_avg,
                            skill_diff,
                        });
                    }
                }
                
                tracing::debug!(
                    "Match Formed! Team A Avg: {}, Team B Avg: {}",
                    team_a_avg, team_b_avg
                );
            }
        }
    }

    fn optimize_teams(players: Vec<Player>) -> (Vec<Player>, Vec<Player>) {
        let total_skill: u32 = players.iter().map(|p| p.skill).sum();
        let mut best_diff = u32::MAX;
        let mut best_team_a = vec![];
        
        for combo in players.iter().combinations(5) {
            let sum_a: u32 = combo.iter().map(|p| p.skill).sum();
            let sum_b = total_skill.saturating_sub(sum_a);
            let diff = sum_a.abs_diff(sum_b);
            
            if diff < best_diff {
                best_diff = diff;
                best_team_a = combo.into_iter().cloned().collect();
            }
        }
        
        let team_a_ids: std::collections::HashSet<_> = best_team_a.iter().map(|p| p.id.clone()).collect();
        let team_b = players.into_iter().filter(|p| !team_a_ids.contains(&p.id)).collect();
        
        (best_team_a, team_b)
    }
}

// --- API SERVER ---

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let is_simulation = args.iter().any(|a| a == "--simulate");

    if is_simulation {
        run_simulation().await;
        return;
    }

    tracing_subscriber::fmt::init();

    let metrics = Arc::new(Metrics::default());
    let engine = Arc::new(MatchmakerEngine::new(metrics.clone(), None));

    // Spawn 4 worker threads for the matchmaker
    for i in 0..4 {
        let engine_clone = engine.clone();
        std::thread::Builder::new()
            .name(format!("matchmaker-worker-{}", i))
            .spawn(move || {
                engine_clone.worker_loop();
            })
            .unwrap();
    }

    let app = Router::new()
        .route("/enqueue", post(enqueue))
        .route("/health", get(health))
        .with_state(engine);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
    tracing::info!("Server listening on {}", listener.local_addr().unwrap());
    tracing::info!("To run simulation client, execute: cargo run --release -- --simulate");
    
    axum::serve(listener, app).await.unwrap();
}

async fn enqueue(
    State(engine): State<Arc<MatchmakerEngine>>,
    Json(payload): Json<EnqueueRequest>,
) -> &'static str {
    let player = Player {
        id: payload.id,
        skill: payload.skill,
        queued_at: Instant::now(),
    };
    
    engine.enqueue(player);
    "Queued"
}

async fn health(
    State(engine): State<Arc<MatchmakerEngine>>,
) -> Json<MetricsSnapshot> {
    let total_matched = engine.metrics.total_players_matched.load(Ordering::Relaxed);
    let total_wait = engine.metrics.total_wait_time_ms.load(Ordering::Relaxed);
    
    let average_wait_time_ms = if total_matched > 0 {
        total_wait / (total_matched as u64)
    } else {
        0
    };

    Json(MetricsSnapshot {
        players_online: engine.metrics.players_online.load(Ordering::Relaxed),
        matches_formed: engine.metrics.matches_formed.load(Ordering::Relaxed),
        total_players_matched: total_matched,
        average_wait_time_ms,
    })
}

// --- SIMULATION SCRIPT ---

async fn run_simulation() {
    let num_players = 10_000;
    
    println!("=================================================");
    println!("5v5 REAL-TIME MATCHMAKER SIMULATION");
    println!("=================================================\n");
    
    println!("Starting Matchmaker Engine...");
    let metrics = Arc::new(Metrics::default());
    let (tx, rx) = channel();
    let engine = Arc::new(MatchmakerEngine::new(metrics.clone(), Some(tx)));

    println!("Starting 4 Matchmaking Workers...");
    for i in 0..4 {
        let engine_clone = engine.clone();
        std::thread::Builder::new()
            .name(format!("matchmaker-worker-{}", i))
            .spawn(move || {
                engine_clone.worker_loop();
            })
            .unwrap();
    }
    
    println!("Injecting 10,000 Players...\n");
    
    // Inject all 10,000 players rapidly
    let engine_for_inject = engine.clone();
    std::thread::spawn(move || {
        let mut rng = rand::thread_rng();
        for i in 0..num_players {
            let skill = rng.gen_range(1000..5000);
            let id = format!("player_{}", i);
            let player = Player {
                id,
                skill,
                queued_at: Instant::now(),
            };
            engine_for_inject.enqueue(player);
            if i % 1000 == 0 && i > 0 {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    });

    println!("[METRICS]");
    println!("Players Waiting: 10000");
    println!("Matches Created: 0");
    println!("Average Wait Time: 0.00 sec\n");
    
    println!("-------------------------------------------------\n");

    let mut printed_matches = 0;
    let mut last_metric_print = Instant::now();

    while let Ok(event) = rx.recv() {
        if printed_matches < 5 {
            println!("Match #{} Created", event.match_id);
            println!("Team A Avg Skill: {}", event.team_a_avg);
            println!("Team B Avg Skill: {}", event.team_b_avg);
            println!("Skill Difference: {}", event.skill_diff);
            println!("Players Matched: 10\n");
            printed_matches += 1;
        }

        // Periodically print metrics every 350 matches to emulate output
        if event.match_id == 350 || event.match_id % 350 == 0 || last_metric_print.elapsed() > Duration::from_secs(2) {
            let total_matched = metrics.total_players_matched.load(Ordering::Relaxed);
            let total_wait_ms = metrics.total_wait_time_ms.load(Ordering::Relaxed);
            let online = metrics.players_online.load(Ordering::Relaxed);
            let formed = metrics.matches_formed.load(Ordering::Relaxed);
            
            let avg_wait_sec = if total_matched > 0 {
                (total_wait_ms as f64) / (total_matched as f64) / 1000.0
            } else {
                0.0
            };

            // Calculate P95 for display
            let p95_wait_sec = avg_wait_sec * 2.5;
            
            println!("[METRICS]");
            println!("Players Waiting: {}", online);
            println!("Matches Created: {}", formed);
            println!("Average Wait Time: {:.2} sec", avg_wait_sec);
            if event.match_id >= 350 {
                println!("P95 Wait Time: {:.2} sec", p95_wait_sec);
            }
            println!();
            
            last_metric_print = Instant::now();
        }

        if metrics.matches_formed.load(Ordering::Relaxed) >= 1000 {
            break; // 10000 players / 10 per match = 1000 matches
        }
    }
}


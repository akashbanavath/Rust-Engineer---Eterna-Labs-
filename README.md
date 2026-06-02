# Eterna Matchmaker

A highly concurrent, thread-safe 5v5 matchmaking engine written in Rust. The service dynamically pairs players into balanced teams based on their skill ratings while optimizing for low wait times and tight skill distributions.

## Architecture

The system is designed with two core components:
1. **HTTP API Server (`axum`)**: Provides `/enqueue` and `/health` endpoints to ingest players and monitor the system state.
2. **Matchmaker Engine**: A background worker pool that continuously scans the player pool, selects "seed" players, and clusters similar players around them to form 5v5 matches.

## Engineering Challenges

**1. Lock Contention in High Concurrency**
Traditional locking mechanisms (e.g., locking the entire queue while searching for a match) would cripple throughput. 
*Solution*: The engine uses a lock-free `SkipMap` (from `crossbeam-skiplist`) to index players by skill level. This allows concurrent insertion and iteration. Instead of a global lock, each player is wrapped in an `Arc<Mutex>` so we only lock individual players when attempting to place them in a match.

**2. Fair and Tight Matchmaking**
Finding 10 players of similar skill is straightforward; however, balancing them so that the two teams (Team A and Team B) have an identical (or nearly identical) average skill is an NP-hard partition problem.
*Solution*: When 10 players are selected, the system calculates all possible 5-player combinations (using `itertools::combinations`) to find the partition that minimizes the absolute skill difference between the two teams. Since `C(10, 5) = 252`, this combinatorial optimization runs in sub-millisecond time.

**3. Dynamic Wait-Time Tolerance**
Players waiting too long should eventually find a match, even if the skill gap is slightly larger.
*Solution*: The search window expands dynamically based on the queue duration. The tolerance is given by `base_tolerance + (wait_time_secs * rate)`. This ensures that P95 wait times remain strictly bounded.

## Algorithmic Trade-offs

* **SkipMap vs. Sorted Vector**: A `SkipMap` provides `O(log N)` insertions and concurrent iteration, whereas a sorted `Vec` would require `O(N)` shifting and a global `RwLock`. The trade-off is higher memory overhead for the SkipMap nodes, which is negligible given the CPU performance gains.
* **Combinatorial Optimization vs. Greedy Partition**: We chose a brute-force combinatorial check for the 10 players because 252 combinations is trivial for a modern CPU. This guarantees the absolute best team balance compared to a greedy sorting approach, trading a tiny fraction of CPU time for significantly better match quality.

## Time and Space Complexity

* **Insertion (Enqueue)**: `O(log N)` time complexity (due to `SkipMap` insertion), `O(1)` space per player.
* **Match Search**: `O(K)` time where `K` is the number of players inspected within the tolerance bounds. In a well-populated queue, this is nearly `O(1)` as dense clusters form.
* **Team Optimization**: `O(C(10, 5)) = O(1)` constant time since the matchmaking size is fixed at 10.
* **Space Complexity**: `O(N)` overall, where `N` is the number of players waiting in the queue. Memory is safely reclaimed as players are removed upon being matched.

## Scaling Challenges

* **Vertical Scaling**: The engine scales perfectly across CPU cores since the worker threads independently traverse the lock-free map. Using atomics (`AtomicUsize`) for metrics avoids bottlenecks.
* **Horizontal Scaling (Future work)**: Currently, the system is designed for a single node. To scale horizontally across multiple servers, the `SkipMap` would need to be replaced by a distributed in-memory datastore like Redis (using Sorted Sets), though this would re-introduce network latency into the matchmaking loop.

## How to Run

### Run the Server
```bash
cargo run --release
```
* The server will start on `http://localhost:3000`. You can send POST requests to `/enqueue`.

### Run the Simulation
```bash
cargo run --release -- --simulate
```
* This boots up an embedded load test, instantly injecting 10,000 players into the lock-free pool.
* 4 worker threads will dynamically crunch combinations and output the generated matches and system metrics in real-time.

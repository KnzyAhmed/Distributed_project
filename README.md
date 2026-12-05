# Cloud P2P Image Sharing

A distributed system in **Rust** for sharing images with access control. A small cloud cluster "encrypts" each
image by embedding its viewing permissions inside the pixels, and users then share the images **directly with each
other**, peer to peer. The owner stays in control: they can change or revoke another user's access after sharing,
even while that user is offline.

Built for CSCE 4411 *Fundamentals of Distributed Systems* at The American University in Cairo (Fall 2025,
Dr. Amr El Kadi) by **Michael Reda, Knzy Elmasry, Freddy Amgad and Andrew Aziz**.

[![Simulation of the cluster: three servers elect a leader with Raft, the leader delegates images to the least-loaded server, the leader crashes and a new one is elected](docs/demo/cluster-demo.gif)](https://knzyahmed.github.io/Distributed_project/)

*Recording of the browser simulation: the servers elect a leader, the client sends 10 images, the leader crashes
mid-run, a new leader takes over and the crashed server rejoins. [Full-quality video (MP4)](docs/demo/cluster-demo.mp4).*

**▶ [Try the interactive simulation](https://knzyahmed.github.io/Distributed_project/)**: watch the servers elect a
leader, crash one, send images through the load balancer, and follow a photo being shared and revoked, all in your
browser. The page also charts the recorded stress-test results.

> This is a cleaned-up fork of the team repository,
> [michaelreda20/Distributed_project](https://github.com/michaelreda20/Distributed_project). It is built from the
> team's final branch, which holds the complete Phase 2 code, with build output removed and the files reorganised.
> The full commit history is kept.

## What it does

| Part | What it is | Key ideas |
|---|---|---|
| **Cloud cluster** (`server`) | 3+ servers that process images | **Raft** leader election, metric-based **load balancing** (the leader hands work to the least-loaded node), **LSB steganography** |
| **Directory service** (`directory_server`) | 3 replicas that track who is online and what they share | Replication between nodes, persistence to disk, heartbeat-based liveness, **store-and-forward** queue for offline users |
| **Peers** (`client`) | Every user runs one | Direct TCP image transfer between users, view requests and approvals, remote permission updates |
| **Desktop app** (`p2p-image-sharing-gui/`) | Tauri + React front end for peers | Go online/offline, discover peers, request and approve images, notifications, permission control |
| **Server dashboard** (`serverGui/`) | Tauri + React control panel for the cluster (prototype) | Start/stop servers, simulate a failure, view logs |

```mermaid
flowchart LR
    subgraph Cloud["Cloud cluster (Raft)"]
        S1[Server 1] <--> S2[Server 2] <--> S3[Server 3]
    end
    subgraph DoS["Directory service (replicated)"]
        D1[Dir 1] <--> D2[Dir 2] <--> D3[Dir 3]
    end
    A[Peer: alice] -- "1. protect image" --> Cloud
    A -- "2. register, heartbeat" --> DoS
    B[Peer: bob] -- "3. discover peers" --> DoS
    B -- "4. request views" --> A
    A -- "5. send image directly (P2P)" --> B
    A -. "6. update or revoke access (queued if bob is offline)" .-> DoS
```

### How a shared image is protected

1. The owner sends an image to the cluster. The client finds the current Raft leader; the leader compares each
   node's load score (CPU, open connections, response time, reported on the Raft heartbeats) and either processes
   the image itself or forwards it to a less busy follower.
2. The server writes the owner's permissions (who may view the image and how many times) and a default
   "access denied" image into the least significant bits of the image's pixels.
3. The owner shares the protected image directly with another peer. When that peer opens it, the client reads the
   embedded permissions: an authorised user sees the real image and their remaining views go down; anyone else
   sees the default image.
4. The owner can later change the quota, or set it to zero to revoke access. If the other user is offline, the
   directory service stores the update and delivers it the next time they come online.

### Design choices

- **Raft rather than the Bully algorithm.** With Bully, a recovered server with a higher ID immediately forces a new
  election and takes over from a working leader. In Raft a recovered server rejoins as a follower, so a recovery
  does not disrupt the cluster.
- **Only the leader accepts client requests.** Followers turn requests away and the client retries until it reaches
  the leader, which gives every request a single, consistent entry point. The leader then delegates the work as
  described above, so it coordinates without doing all of it.
- **A single surviving server keeps working.** If a server cannot reach any of its peers during an election, it
  promotes itself to leader instead of waiting for a majority that cannot form, so the service stays up with only
  one server left (`src/raft.rs`).
- **Async networking, separate threads for heavy work.** Servers run on the Tokio async runtime, which handles many
  client connections, Raft heartbeats and metrics requests on a small pool of threads. The CPU-heavy steganography
  runs on a separate blocking thread pool so it never stalls that event loop.
- **TCP everywhere.** Raft messages, client requests and image transfers all need reliable, ordered delivery, which
  TCP provides without extra application logic.

## Repository layout

```
src/
  lib.rs                        shared types and the load-score calculation
  raft.rs                       Raft leader election
  lsb.rs                        LSB steganography
  directory_service.rs          directory service: replication, persistence, liveness, pending updates
  p2p_protocol.rs               peer-to-peer transfer protocol
  bin/
    server.rs                   cloud server (Raft + load balancing)
    server_No_load_Balancing.rs the same server without load balancing, for comparison
    directory_server.rs         directory service node
    client.rs                   peer client (command line)
    stress_test.rs              load generator
    server_gui.rs               earlier server variant
  unified_image.png             default "access denied" image
p2p-image-sharing-gui/          desktop app for peers (Tauri + React)
serverGui/                      cluster dashboard (Tauri + React, prototype)
stress-tests/                   raw stress-test reports, one folder per scenario
docs/                           project reports, and the simulation website (index.html, sim.js)
servers.conf                    cloud server addresses
run_stress_loops.sh             runs the stress test at increasing load
my_image.png                    sample image
```

## Running it

You need a recent stable **Rust** toolchain. The two desktop apps also need **Node.js** and the
[Tauri prerequisites](https://tauri.app/start/prerequisites/).

```bash
cargo build --release
export RUST_LOG=info        # Windows: set RUST_LOG=info
```

The code is configured for the three lab machines it was demonstrated on (`10.7.57.x`). To run everything on one
machine, point it at localhost first:

- `servers.conf`: replace the three lines with `127.0.0.1:8080`, `127.0.0.1:8081` and `127.0.0.1:8082`.
- Directory servers: the client's default list is `DIRECTORY_SERVERS` at the top of `src/bin/client.rs`. Either
  edit it or pass `--directory 127.0.0.1:9000` to every client command, as below.

### 1. Start the cloud cluster (three terminals, from the repository root)

```bash
cargo run --release --bin server -- 8080 server1 127.0.0.1:8081 127.0.0.1:8082
cargo run --release --bin server -- 8081 server2 127.0.0.1:8080 127.0.0.1:8082
cargo run --release --bin server -- 8082 server3 127.0.0.1:8080 127.0.0.1:8081
```

Each server also uses its port + 1000 for Raft messages, + 2000 for load metrics and + 3000 for delegated work.
A leader is elected within a few seconds (election timeout 4-10 s, heartbeat every 2 s).

### 2. Start the directory service (three terminals)

```bash
cargo run --release --bin directory_server -- 9000 dir1 127.0.0.1:9001 127.0.0.1:9002
cargo run --release --bin directory_server -- 9001 dir2 127.0.0.1:9000 127.0.0.1:9002
cargo run --release --bin directory_server -- 9002 dir3 127.0.0.1:9000 127.0.0.1:9001
```

Each node saves its state to `directory_state_<id>.json`, so a restarted node picks up where it left off.

### 3. Use it as two peers

A peer shares the images in the folder it is started from.

```bash
# alice protects an image and goes online
cargo run --release --bin client -- encrypt --input my_image.png --owner alice
cargo run --release --bin client -- start-peer --username alice --port 8001 --directory 127.0.0.1:9000

# bob finds alice, lists her images and asks for 3 views
cargo run --release --bin client -- discover-peers --username bob --directory 127.0.0.1:9000
cargo run --release --bin client -- list-peer-images --username bob --peer alice --directory 127.0.0.1:9000
cargo run --release --bin client -- request-image --username bob --peer alice --image-id my_image.png --views 3 --directory 127.0.0.1:9000

# alice approves the request; bob checks the result
cargo run --release --bin client -- check-requests --username alice --directory 127.0.0.1:9000
cargo run --release --bin client -- respond-request --owner alice --request-id <id> --accept --directory 127.0.0.1:9000
cargo run --release --bin client -- check-notifications --username bob --directory 127.0.0.1:9000

# bob opens the image; alice later revokes his access (this works even if bob is offline)
cargo run --release --bin client -- view --input <received image> --user bob
cargo run --release --bin client -- remote-update-permissions --owner alice --target-user bob --image-id my_image.png --new-quota 0 --directory 127.0.0.1:9000
```

`cargo run --bin client -- --help` (or `<command> --help`) lists every option.

### Desktop apps

```bash
cd p2p-image-sharing-gui     # or serverGui
npm install
npm run tauri dev
```

## Stress testing

```bash
cargo build --release --bin stress_test
./target/release/stress_test -n 1000 -t 10 -i my_image.png -s servers.conf
./run_stress_loops.sh        # 10 runs at increasing load
```

The tool retries with exponential backoff, follows leader changes and checks that every returned image is a valid
PNG. The reports in [`stress-tests/`](stress-tests/) (3-server cluster, November 2025; every run is listed in
[`stress-tests/README.md`](stress-tests/README.md)) show:

| Scenario (`stress-tests/` folder) | Requests per run | Success rate | Average response time |
|---|---|---|---|
| Load balancing, no faults (`lb-no-faults/`) | 100 – 1,000 | 99.3 – 100% | 4 s – 86 s |
| No load balancing (`no-lb/`) | 100 – 1,000 | 100% in 9 of 10 runs (81.5% in one) | 4 s – 40 s |
| Load balancing, servers crashed during the run (`lb-with-fault-injection/`) | 100 – 1,000 | 62 – 94% | 5 s – 314 s |
| Peak run (`peak/`) | 10,000 on 100 threads | 98.1% | 45 s |

`early-runs/` holds the first trial runs. Every image that came back was a valid PNG. At the higher loads in these
runs, the cluster without load balancing had lower average response times than the one with it.

## Known limitations

- **Hard-coded addresses.** Lab IPs appear in `servers.conf`, `src/lib.rs` (`ADDR`), `src/bin/client.rs`
  (`DIRECTORY_SERVERS`), `p2p-image-sharing-gui/src/App.jsx` and `p2p-image-sharing-gui/src-tauri/src/main.rs`,
  which also reads `servers.conf` from an absolute path on one team member's machine.
- **The server dashboard is a prototype.** Its performance charts show randomly generated sample data rather than
  live metrics, and "simulate failure" always stops the server on port 8082.
- **Access control is enforced by the client.** Permissions are embedded in the image, not cryptographically
  protected, so the scheme relies on peers running the official client (as the final report explains).

## Documents

- [`docs/final-report.pdf`](docs/final-report.pdf): design choices, use cases and performance analysis (Phase 2).
- [`docs/project-brief.pdf`](docs/project-brief.pdf): the course project specification.
- [`docs/phase1-setup-guide.pdf`](docs/phase1-setup-guide.pdf): the Phase 1 setup guide (cluster and image protection only).

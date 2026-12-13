# solid-jobs (Rust)

Jobs d'arrière-plan en Rust au-dessus de [SolidEngine](../solid-engine) : tâches typées, retries avec backoff,
livraison par bail (lease) avec fencing, intercepteurs et événements de cycle de vie.
C'est l'équivalent Rust du gem Ruby [`solid-jobs`](../solid-jobs), avec le même format d'enveloppe.

## Périmètre

| | Ruby `solid-jobs` | `solid-jobs` Rust |
|---|---|---|
| Backend SolidEngine (unix / tcp) | oui | oui |
| Backend mémoire (tests) | oui (`Lab`) | oui (`memory://`, `Lab`) |
| Backend Redis | oui | **non** (hors périmètre) |
| Contrôle de nœuds, Catalog, Observations, Console | oui (Redis) | **non** |
| Exécution | Ractors | threads (un par worker) |

## Installation

```toml
[dependencies]
solid-jobs = "0.1"
serde = { version = "1", features = ["derive"] }
```

## Définir une tâche

```rust
use serde::{Deserialize, Serialize};
use solid_jobs::{Context, RetryDecision, Task, TaskError, TaskOptions};

#[derive(Serialize, Deserialize)]
struct SendEmail { to: String }

impl Task for SendEmail {
    const NAME: &'static str = "SendEmail"; // stable : le renommer orpheline les jobs en file

    fn options() -> TaskOptions {
        TaskOptions::default().channel("critical").max_failures(10).priority(5)
    }

    fn execute_task(self, ctx: &Context) -> Result<(), TaskError> {
        if ctx.interrupted() { return Err("arrêt demandé".into()); }
        Ok(())
    }

    fn retry_delay(failure_count: u32, _e: &TaskError, _env: &solid_jobs::Envelope) -> Option<RetryDecision> {
        (failure_count == 1).then_some(RetryDecision::Delay(5.0)) // Drop / Archive possibles
    }

    fn after_final_failure(_env: &solid_jobs::Envelope, _e: &TaskError) { /* alerte */ }
}
```

## Publier

```rust
let client = solid_jobs::Client::connect(solid_jobs::Config::new("unix:///tmp/solid.sock"))?;
SendEmail { to: "a@b.c".into() }.enqueue(&client)?;
SendEmail { to: "a@b.c".into() }.enqueue_after(&client, std::time::Duration::from_secs(60))?;
```

Options résolues : défauts de `Config` < `Task::options()` < `SubmitOptions` (via `with_options`).

## Exécuter

```rust
let registry = solid_jobs::Registry::new().register::<SendEmail>();
let conductor = solid_jobs::Conductor::start(client, registry)?;
// ...
conductor.stop(); // arrêt gracieux, attend `shutdown_timeout`
```

Ou en CLI, avec vos tâches compilées dans votre binaire (voir `examples/worker.rs`) :

```
SOLID_JOBS_URL=unix:///tmp/solid.sock cargo run --example worker -- \
  --concurrency 8 --channel critical,5 --channel default --channel-order weighted
```

Options : `--url`, `--concurrency`, `--channel nom[,poids]`, `--channel-order weighted|priority|shuffle`,
`--lease-ms`, `--shutdown-timeout`, `--auth-token` (env `SOLID_JOBS_URL`, `SOLID_JOBS_AUTH_TOKEN`).

## Configuration

`Config::new(url)` : `concurrency` (5), `shutdown_timeout` (25 s), `lease_ms` (30 000), `channels`,
`channel_order`, `retry_delays(base, max)` (15 s / 3600 s), `request_timeout`, `idle_sleep`,
`channel_id(nom, id)`, `use_publish_interceptor`, `use_execute_interceptor`, `subscribe`,
`prefetch(n)` (1 par défaut : un job par aller-retour, ordre des canaux strict ; 100 conseillé pour le débit).

Avec `prefetch(n)`, le conducteur garde une **réserve partagée** de `n × concurrency` jobs réservés d'un coup
(`ClaimBatch`) ; le premier worker libre prend le suivant, donc un job lent ne retient pas ceux qui le suivent. Les
ACK sont groupés par worker (`AckBatch`). Compromis : un job plus prioritaire arrivé entre-temps passe après ceux de la
réserve. Le heartbeat prolonge tous les jobs de la réserve et ceux en cours ; à l'arrêt, ceux qui n'ont pas démarré
sont rendus immédiatement. Un ACK groupé n'attend jamais plus de 100 ms ni plus de `lease_ms / 10`. Avec un ancien moteur sans requêtes par lot, le client revient
automatiquement à un job par requête.

URL : `unix:///chemin.sock`, `tcp://hote:port` (avec `auth_token`) ou `memory://`.

## Sémantique de livraison

- **Au moins une fois** : un job réservé dont le worker disparaît est relivré à l'expiration du bail.
  Les tâches doivent être idempotentes.
- Le bail est prolongé tous les `lease_ms / 3` tant que la tâche tourne.
- **Fencing** : un ack/nack d'une réservation périmée est rejeté par le moteur et ignoré (journalisé) par le worker.
- Échecs : `max_failures` retries au plus (ou fenêtre `retry_within` en secondes), backoff exponentiel plafonné
  avec jitter. Une tâche inconnue ou dont les arguments sont invalides passe directement en `dead`.
- Une panique dans une tâche est un échec ordinaire ; le worker continue.
- Le canal du moteur est `crc32(nom) % 65535 + 1`, sauf si fixé avec `channel_id`.

## Événements

`job.enqueued`, `job.reserved`, `job.started`, `job.completed`, `job.failed`, `job.retry_scheduled`,
`job.acknowledged`, `job.dead` via `Config::subscribe`. Les arguments des tâches n'y figurent jamais.

## Tests

`Lab::new(Config::new("memory://"), registry)` capture les publications et exécute les jobs de façon synchrone
(`captured`, `execute_next`, `drain`).

## Benchmark : solid-jobs (SolidEngine) vs apalis-redis

Banc : `../benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis` (même méthodologie que
`../benchmark_sidekiq_solid-jobs`). File pré-remplie de 1 000 jobs, processus worker neuf par mesure,
médiane de 6 répétitions (ordre des systèmes alterné), concurrence 1/2/4/8, latences échantillonnées sur 1 job
sur 4, CPU et RSS crête du processus worker (`getrusage`). Charges : `cpu` (boucle de 100 000 itérations),
`io` (5 ms), `mixed`, `noop`. macOS (relancé le 2026-12-09 sur SolidEngine `fa2f6a0`), 12 CPU logiques, serveurs en boucle locale. **64 mesures, 0 erreur.**

```
cd ../benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis && cargo build --release
./target/release/benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis \
  --engine-bin ../solid-engine/target/release/solid-engine-server --redis-bin $(which redis-server)
```

Systèmes : `apalis-redis` (réglages par défaut : lots de 10, résultats et événements écrits), `apalis-redis-tuned`
(lots de 100, sans résultats ni événements), `solid-jobs` sur SolidEngine en durabilité `memory` et `balanced`.
Débit en jobs/s (rapport à `apalis-redis` par défaut) :

| Charge | Workers | apalis-redis | apalis tuned | solid-jobs memory | solid-jobs balanced |
|---|---:|---:|---:|---:|---:|
| noop | 1 | 23 293 | 46 089 (1,98x) | 15 237 (0,65x) | 422 (0,02x) |
| noop | 4 | 27 622 | 67 771 (2,45x) | 35 815 (1,30x) | 1 554 (0,06x) |
| noop | 8 | 27 777 | 70 716 (2,55x) | 53 565 (1,93x) | 3 099 (0,11x) |
| cpu | 1 | 7 535 | 8 437 (1,12x) | 6 262 (0,83x) | 421 (0,06x) |
| cpu | 4 | 16 304 | 24 281 (1,49x) | 18 807 (1,15x) | 1 540 (0,09x) |
| cpu | 8 | 19 953 | 34 956 (1,75x) | 36 641 (1,84x) | 3 172 (0,16x) |
| io | 1 | 150 | 149 (0,99x) | 158 (1,05x) | 118 (0,79x) |
| io | 8 | 1 203 | 1 185 (0,98x) | 1 281 (1,06x) | 1 081 (0,90x) |
| mixed | 1 | 289 | 293 (1,01x) | 291 (1,01x) | 158 (0,55x) |
| mixed | 8 | 2 392 | 2 373 (0,99x) | 2 477 (1,04x) | 1 676 (0,70x) |

Sous macOS, `balanced` s'effondre avec le SolidEngine actuel (claims durables avant la réponse, AD-4) : l'attente de
durabilité domine, ce qui n'est pas représentatif de Linux (tableau suivant).

### Linux (Docker, arm64, 12 CPU, mêmes paramètres)

Même banc compilé et exécuté dans un conteneur `rust:latest` (Redis du paquet Debian), le 2026-12-09. Docker Desktop
passe par une VM : ce n'est pas du Linux natif. Rapport complet : `results/linux/report-docker.md.{md,csv}`.

| Charge | Workers | apalis-redis | apalis tuned | solid-jobs memory | solid-jobs balanced |
|---|---:|---:|---:|---:|---:|
| noop | 1 | 11 299 | 20 990 (1,86x) | 7 385 (0,65x) | 2 174 (0,19x) |
| noop | 4 | 15 967 | 42 962 (2,69x) | 19 240 (1,20x) | 7 255 (0,45x) |
| noop | 8 | 17 133 | 53 868 (3,14x) | 34 340 (2,00x) | 10 382 (0,61x) |
| cpu | 1 | 5 876 | 6 960 (1,18x) | 4 336 (0,74x) | 1 958 (0,33x) |
| cpu | 4 | 11 896 | 20 972 (1,76x) | 13 556 (1,14x) | 6 620 (0,56x) |
| cpu | 8 | 13 956 | 31 569 (2,26x) | 28 912 (2,07x) | 11 302 (0,81x) |
| io | 1 | 139 | 138 (0,99x) | 155 (1,12x) | 131 (0,94x) |
| io | 8 | 1 134 | 1 099 (0,97x) | 1 369 (1,21x) | 1 397 (1,23x) |
| mixed | 1 | 272 | 276 (1,01x) | 289 (1,06x) | 239 (0,88x) |
| mixed | 8 | 2 345 | 2 264 (0,97x) | 2 763 (1,18x) | 2 718 (1,16x) |

Lecture Linux : `balanced` est 3 à 4 fois plus rapide que sous macOS (cpu à 8 workers : 11 302 contre 3 172 jobs/s) et
passe devant apalis par défaut en io et mixed, mais reste derrière en cpu et noop. `memory` est devant apalis par défaut
dès 4 workers (≈ 2x à 8 workers en cpu et noop) et devant en io/mixed (+6 % à +21 %), mais derrière apalis réglé en noop
(34 k contre 54 k à 8 workers) et à 1 worker.

Publication séquentielle (jobs/s) : solid-jobs 29 000–32 000 (noop/cpu) contre ≈ 19 500 pour apalis-redis, soit ≈ 1,5x.
Mémoire du processus worker : 7 MiB (solid-jobs) contre 8 MiB (apalis), sans RSS marginal mesurable par worker.

Lecture :
- **Contre apalis-redis par défaut** (`memory`), solid-jobs est derrière à 1 worker (−17 % à −35 % en noop/cpu), puis devant dès
  4 workers : +30 % à +93 % en noop, +15 % à +84 % en cpu. En `io` et `mixed` (jobs dominés par l'attente), l'écart
  est de 1 % à 6 % en faveur de solid-jobs. `balanced` n'est pas compétitif sous macOS.
- **Contre apalis-redis réglé, sans prefetch** (`prefetch` = 1, un job par aller-retour), solid-jobs reste derrière dès qu'il y a du travail à débiter : 1,9x à 2,5x en noop à 4 et 8 workers ; à 8 workers en cpu, parité (36 641 contre 34 956). En `io` et `mixed`, égalité (à 1–2 % près). Le tableau ci-dessus est mesuré avec `prefetch(1)`.
- Le débit de solid-jobs monte avec les workers (noop : 15 → 54 k jobs/s) alors que celui d'apalis par défaut stagne
  autour de 23–28 k (efficacité de passage à l'échelle 15 % à 8 workers contre 34 % pour solid-jobs).
- **Coût CPU** : à 8 workers en noop, solid-jobs consomme 0,05 CPU-s/1 000 jobs (≈ 2 cœurs) contre 0,019 pour apalis ;
  les workers sont des threads qui interrogent le moteur (`idle_sleep` 1 ms dans ce banc), alors qu'apalis est asynchrone.
  En cpu, le coût par job est comparable (0,12–0,16 contre 0,12–0,13).
- Latence d'exécution identique en cpu (≈ 0,10 ms). En io, elle est de 6,26 ms contre 6,8 ms (granularité de `sleep` sous macOS,
  `std::thread::sleep` contre `tokio::time::sleep`).

### Avec `prefetch` (SolidEngine ≥ 1.2, `memory`, 8 workers, `BENCH_PREFETCH=n`)

Le goulot du tableau précédent était le client : 2 allers-retours par job. Isolé par une file mémoire locale (sans
moteur, noop : 59 k jobs/s, cpu : 49 k) puis par SolidEngine (noop : 37 k, cpu : 27 k). Avec réservation et ACK par lots :

| Charge (8 workers) | prefetch 1 | p10, réserve privée | p100, réserve privée | p10, réserve partagée | **p100, réserve partagée** | apalis tuned |
|---|---:|---:|---:|---:|---:|---:|
| noop | 40 673 | 143 963 | 279 496 | 75 608 | **235 329** | 69 743 |
| cpu | 27 236 | 50 818 | 47 077 | 42 011 | **63 037** | 35 190 |
| io | 1 272 | 1 257 | 922 | 1 292 | **1 303** | 1 202 |
| mixed | 2 462 | 2 460 | 1 695 | 2 531 | **2 555** | 2 417 |

- **Réserves privées (une par worker)** : prefetch 100 dégradait io et mixed (−27 % et −31 %) : un worker gardait ses
  100 jobs pendant que les autres étaient inactifs (head-of-line blocking, 1 000 jobs seulement).
- **Réserve partagée, `prefetch(100)`** : io et mixed sont corrigés (égalité avec apalis, ±8 %), cpu monte à 63 k
  (×1,8 apalis réglé), noop à 235 k (×3,4), au prix de −16 % en noop face à la réserve privée (contention du verrou).
- **Réserve partagée, `prefetch(10)`** : trop petite pour 8 workers (80 jobs, tous attendent le remplissage) ; préférer 100.
- Garanties inchangées : chaque ACK du lot est vérifié par son jeton de fencing, le heartbeat prolonge aussi les jobs préchargés.
- Non mesuré avec la réserve partagée : 1, 2 et 4 workers. Rapports : `results/prefetch/` et `results/shared/` du dossier du banc.

### 100 000 jobs, producteur concurrent à backlog borné (SolidEngine ≥ 1.2, `prefetch(100)`)

Le producteur (4 tâches, lots de 100) tourne pendant la consommation ; le backlog est borné par `BENCH_STREAM`.
Commande : `BENCH_STREAM=<backlog> BENCH_PRODUCERS=4 BENCH_BATCH=100 BENCH_PREFETCH=100 ./target/release/benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis --targets apalis-redis-tuned,solid-jobs-memory --workloads noop,cpu --concurrency 1,4,8 --jobs 100000 --repeats 3`.

Publication seule (`--produce-only`, lots de 200, jobs/s) : apalis 188 k / 227 k / 220 k contre solid-jobs 391 k / 1,17 M / 1,42 M (1 / 4 / 8 producteurs ; solid-jobs sans `PublishBatch` : 88 k à 8 producteurs).

noop, jobs/s selon le backlog (4 workers) : apalis 50 773 (500), 26 571 (2 000), 10 887 (7 000) ; au-delà d'environ 8 000, `worker.run()` s'arrête avec `too many results to unpack`. Le coût du polling Lua d'apalis-redis 1.0.0 croît donc avec le backlog (limite de cette version, pas de Redis). Comparaison à backlog faible :

| noop | Workers | apalis tuned | solid-jobs | Écart |
|---|---|---|---|---|
| backlog 200 | 1 / 4 / 8 | 46 478 / 61 261 / 62 154 | 143 499 / 155 443 / 155 692 | ×2,5 à ×3,1 |
| backlog 500 | 1 / 4 / 8 | 37 698 / 48 904 / 49 644 | 264 214 / 315 514 / 301 606 | ×6,1 à ×7,0 |

cpu, backlog 5 000, 8 workers : apalis 12 033 contre solid-jobs 74 200 (×6,2) ; à 1 et 4 workers : ×1,7 et ×3,7. Ce backlog défavorise apalis ; l'écart dépend du backlog, ne pas le citer comme multiplicateur général. À backlog 200, solid-jobs est limité par l'alimentation (≈ 155 k).

Réserves :
- Le banc mesure le processus worker seul ; le CPU et la mémoire du serveur (Redis ou SolidEngine) ne sont **pas** inclus.
- Redis sans persistance, contre SolidEngine `memory` et `balanced` (fsync différé) : ni l'un ni l'autre n'est durable.
  `strict` n'est pas mesuré.
- 1 000 jobs par mesure (100 000 pour la section producteur concurrent), une machine ; macOS et Linux sous Docker (VM) donnent des résultats très différents en `balanced` : ne pas extrapoler entre les deux, ni à du Linux natif.
- La charge `cpu` de 100 000 itérations dure ≈ 0,1 ms en Rust (7 ms en Ruby) : elle mesure surtout le coût de la file, pas un calcul.
- Modèles d'exécution différents (threads bloquants contre tâches async) ; apalis par défaut a plus de garanties
  (résultats persistés, événements) que sa variante réglée.
- Rapports complets (latences p50/p95/p99, CPU, RSS) : `../benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis/results/report.{md,csv}`.

## Licence

LGPL-3.0-or-later.

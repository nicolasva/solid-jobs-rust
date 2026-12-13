# Changelog

## Non publié

- `enqueue_many` publie par lots (`PublishBatch`, 256 jobs / 3 MiB par requête, résultat par job, repli job par job sur un ancien serveur) ; nécessite solid-engine ≥ 1.2. Sans effet si des intercepteurs de publication sont configurés (chemin job par job).
- Refill anticipé de la réserve partagée (quand il reste ≤ 25 % des jobs), un seul refill à la fois, sans boucle sur file vide.
- `Config::prefetch(n)` : réservation par lots (`ClaimBatch`) et ACK groupés (`AckBatch`), nécessite solid-engine ≥ 1.2 (repli automatique sinon).
- Réserve partagée entre les workers (pas de head-of-line blocking) ; le heartbeat prolonge aussi les jobs préchargés ; à l'arrêt, les jobs non démarrés sont rendus.

## 0.1.0

- Première version : port Rust de `solid-jobs` pour le backend SolidEngine (unix/tcp) et un backend mémoire.
- Tâches typées (`Task`), `Client`, `Registry`, `Conductor` (threads), `Lab`, CLI (`cli::run`).
- Retries avec backoff plafonné + jitter, `retry_delay` (Delay/Drop/Archive), `after_final_failure`.
- Prolongation de bail, fencing, arrêt gracieux, intercepteurs et événements `job.*`.

# PROJECT_PLAN.md — Verifiable Crypto Portofolio Ledger (AI + Blockchain)

Dokumen rencana teknis untuk Claude Code. Berisi keputusan arsitektur, alasan di baliknya,
spesifikasi data dan hashing, desain AI/ML, kontrak, serta roadmap per fase.
Versi 5, 12 Nov 2026. Menggantikan versi 4. Riwayat keputusan ada di bagian 2.

Pasangan dokumen ini: `CLAUDE.md` (filosofi investasi dan cara kerja umum).
Dokumen ini khusus untuk sisi teknologi. Dokumen ini tinggal di `zeNitH-BE/spec/PROJECT_PLAN.md` (bagian 3.1);
setiap repo punya `CLAUDE.md` sendiri yang menunjuk ke sini.

---

## 0. Cara kerja yang diharapkan dari Claude Code

- **Jangan pernah membuat commit sendiri.** Tidak boleh menjalankan `git commit`, `git add`, `git push`, `git tag`, `git merge`, `git rebase`, `git cherry-pick`, `git revert`, `git reset`, `git pull`, atau `gh pr merge`, dalam bentuk apa pun. Yang boleh hanya perintah baca (`git status`, `git diff`, `git log`, `git show`). Semua commit dibuat oleh saya. Saat saya meminta commit message, buat **commit plan terpartisi** sesuai bagian 16.2.
- Kerjakan satu fase dalam satu waktu (lihat bagian 14). Jangan lompat fase.
- Sebelum perubahan yang menyentuh lebih dari 2–3 file, tulis rencana singkat dulu dan minta persetujuan.
- Saya sedang belajar Rust, ML, dan RL. Saat konsep baru muncul pertama kali (ownership, borrowing, `Result` dan `?`, trait, async/`tokio`, Merkle proof, tool calling, walk-forward validation, GRPO, dan seterusnya), jelaskan konsep dan alasannya dulu, baru kode.
- Untuk logika ledger: tulis test dulu untuk invariant pembukuan, baru implementasi.
- Uang dan kuantitas selalu `rust_decimal::Decimal` (Rust) atau `decimal.Decimal` (Python), tidak pernah float. Float (`f64`) hanya untuk statistik di atas deret return (Sharpe, VaR, volatilitas, beta), tidak pernah untuk saldo atau PnL.
- Eksperimen ML wajib memakai pembagian data berbasis waktu (walk-forward). Tidak ada split acak, tidak ada normalisasi yang memakai data masa depan. Setiap run dicatat di `model_runs`.
- Kode Rust harus lolos `cargo fmt` dan `cargo clippy -- -D warnings`.
- Pertahankan ejaan `portofolio` (bukan `portfolio`) di nama, teks, dan dokumentasi.
- Jangan pernah commit secret (API key exchange, API key LLM, private key wallet, password database). Lihat bagian 11.4.
- **Informasi pribadi saya tidak boleh masuk repo mana pun**: total aset/kekayaan, saldo, modal disetor, nominal transaksi asli, dan agregat turunannya. Berlaku untuk kode, komentar, test, fixture, dokumen, notebook, dan commit message. Angka asli tinggal di folder `crypto_analyzer/` lama (di luar semua repo); dokumen ini merujuk ke `crypto_analyzer/KONTEKS_SESI_PORTOFOLIO.md`, tidak mengutip angkanya.
- Jangan pernah menyentuh mainnet. Wallet anchoring adalah wallet testnet khusus.
- Spesifikasi hashing (bagian 5) bersifat beku setelah fase yang memakainya selesai. Mengubahnya membuat anchor lama tidak bisa diverifikasi. Kalau perlu berubah, naikkan versi dan tanyakan saya dulu.
- Tantang keputusan saya kalau menurutmu salah. Saya lebih suka pushback daripada persetujuan.

---

## 1. Tujuan dan positioning

Mengembangkan `crypto_analyzer` (pembukuan portofolio crypto pribadi, metode average cost,
USDT = kas) menjadi aplikasi desktop yang:

1. Saya pakai sendiri sehari-hari untuk mencatat dan menganalisis portofolio.
2. Menjadi showcase portofolio teknologi di bidang AI dan blockchain untuk finance.

Identitas project: **verifiable, quant-grade crypto ledger**. Bukan "finance tracker kedua"
(itu sudah ada di project lain, NoHMoneT). Pembeda utama:

- Ledger append-only yang riwayatnya bisa dibuktikan tidak diubah (anchoring ke HyperEVM testnet).
- Rekonsiliasi buku vs exchange, dengan AI yang menjelaskan selisih dan mengusulkan koreksi.
- Analitik risiko ala fund manager, diperkuat model ML untuk volatilitas, VaR terkalibrasi, regime, dan anomali.
- **Verifiable forecasting**: forecast model di-commit ke chain sebelum hasilnya diketahui, sehingga track record forecast bisa dibuktikan tidak disusun ulang setelah melihat hasil.
- RAG atas catatan dan filosofi investasi pribadi.
- Jalur riset RLVR dengan ledger deterministik sebagai verifier.

---

## 2. Keputusan arsitektur (decision log)

### 2.1 Keputusan yang berlaku

| Keputusan | Alasan |
|---|---|
| Aplikasi desktop Tauri (.exe) dengan frontend React | Dipakai lokal tanpa harus menjalankan server web. Frontend memanggil backend Rust lewat `invoke` (IPC Tauri). |
| Core di Rust, kode Python lama menjadi oracle | Backend Tauri memang Rust. Kebenaran port dijaga differential testing terhadap Python. Rust memberi keamanan tipe untuk kode uang. |
| PostgreSQL 18 + pgvector di Docker | Tipe data keuangan ketat dijaga database. pgvector membuat RAG tidak butuh vector database terpisah. Auto-start Docker membuat aplikasi hampir tanpa command. |
| Ledger sebagai event log append-only | Koreksi lewat reversal entry. Syarat wajib anchoring. |
| Anchoring per batch, dengan tiga stream (ledger, forecast, eksperimen) | Privasi, rate limit RPC, ledger tidak bergantung pada chain. Stream terpisah menyatukan sisi AI dan blockchain (verifiable forecasting, pre-registration eksperimen). |
| Backup terenkripsi otomatis ke luar laptop | Docker tidak membuat data lebih aman. Chain hanya menyimpan hash. |
| LLM default: Sonnet 5.5, effort `high` (eksplisit) | Pilihan saya. Haiku 5.5 untuk tugas murah (canonicalization pertanyaan). |
| LLM tidak menghitung angka dan tidak menulis ke ledger | Angka dari fungsi deterministik. LLM hanya memanggil tool, menjelaskan, dan membuat draft di `proposals`. |
| Cache LLM berbasis maksud (intent + params + versi data) | Hemat token untuk pertanyaan redundan tanpa risiko menyajikan jawaban yang salah angka. |
| `ml-worker` Python di Docker | Ekosistem ML (PyTorch, arch, LightGBM, hmmlearn, scikit-learn) ada di Python. Training dan inference terjadwal menulis hasil ke Postgres; aplikasi Rust hanya membaca. |
| ML memprediksi risiko, bukan arah harga | Return harian hampir tanpa autokorelasi, volatilitas berkluster. Prediksi arah harga hanya sebagai eksperimen riset (R2). |
| Kontrak v2: `verifyLeaf` on-chain, baca mapping (bukan scan log), snapshot harga dari precompile, `streamId` | Lihat bagian 6.3. |
| Owner kontrak immutable (rotasi owner tidak diambil) | Lebih sederhana. Konsekuensi: kehilangan private key anchoring berarti deploy kontrak baru dan memulai stream dari awal. |
| Python tetap sebagai lab riset | Notebook, eksperimen, generator fixture, generator soal RLVR. |
| Polyrepo di GitHub: 4 repo (`zeNitH-FE`, `zeNitH-BE`, `zeNitH-ML`, `zeNitH-CHAIN`) | Pilihan saya. Satu repo per area kerja. Spesifikasi lintas repo tinggal di `zeNitH-BE/spec/` karena core Rust adalah sumber kebenaran hashing (bagian 3.1). |
| Arsitektur hexagonal (ports & adapters) + event sourcing | Logika uang murni dan bisa dites tanpa I/O; database, exchange, chain, dan LLM bisa diganti atau di-mock (bagian 3.2). |
| Commit atomik dengan Conventional Commits, hanya dibuat oleh saya | Setiap perubahan kecil terlacak dan riwayat bisa di-bisect. Larangan commit untuk Claude Code ditegakkan lewat permission rules, bukan hanya instruksi (bagian 16). |

### 2.2 Dipertimbangkan dan ditolak (jangan diusulkan ulang tanpa alasan baru)

- **Web app (React + FastAPI) sebagai produk utama.** Saya ingin aplikasi lokal. Catatan: FastAPI tetap dipakai, tapi hanya sebagai endpoint internal `ml-worker` untuk embedding/rerank di localhost.
- **Tauri + Python sidecar (PyInstaller).** Dua runtime di installer, besar, lambat, sering ditandai antivirus.
- **SQLite.** Tidak punya desimal eksak dan tipe waktu native.
- **Postgres embedded.** Kerumitan server tanpa manfaat dibanding Docker.
- **Kubernetes/ArgoCD untuk project ini.** Sudah saya demonstrasikan di project lain (ComMX).
- **Vector database terpisah.** pgvector di Postgres yang sama sudah cukup untuk skala ini.
- **Cache semantik murni (kemiripan embedding pertanyaan).** "Potong SUI setengah" dan "potong SUI sepertiga" mirip secara embedding tapi jawabannya berbeda angka.
- **Menulis setiap transaksi mentah on-chain.** Membocorkan nominal dan pola trading.
- **"AI memprediksi harga" sebagai fitur produk.** Literatur menunjukkan model kompleks konsisten kalah dari forecast naive di crypto setelah evaluasi out-of-sample yang benar. Tetap dikerjakan sebagai eksperimen (R2).
- **GraphRAG.** Korpus pribadi kecil dengan sedikit entitas; biaya lebih besar dari manfaat. Dievaluasi ulang bila korpus tumbuh besar.
- **CoreWriter (kontrak yang mengirim aksi trading ke HyperCore).** Aplikasi ini read-only terhadap pasar.
- **Data latih RLVR/SFT dari output model komersial.** Jejak penyelesaian dibuat generator kita sendiri secara deterministik.
- **Monorepo.** Lebih mudah untuk perubahan lintas komponen, tapi saya memilih polyrepo. Biaya koordinasinya ditekan dengan spesifikasi yang dibekukan dan versi yang dipin.
- **Microservices di runtime.** Polyrepo adalah organisasi kode, bukan pemecahan runtime. Runtime tetap satu aplikasi desktop + dua container.
- **Satu repo per crate Rust.** Terlalu banyak versi yang harus diselaraskan; crate Rust dikelompokkan dalam satu workspace di `zeNitH-BE`.
- **Polyrepo 6–7 repo (rencana versi 4).** Terlalu terpartisi untuk dikelola sendiri; diringkas menjadi 4 area: fe, be, ml, chain.
- **Memisahkan fe dan be di batas IPC Tauri (fe = React murni, be = src-tauri).** Kontrak antar-repo menjadi tipe TypeScript ↔ Rust yang rawan drift. Dipilih batas di API crate Rust, yang diperiksa compiler.
- **Squash merge.** Menggabungkan semua commit PR menjadi satu, sehingga partisi commit hilang. Pakai rebase merge atau merge commit.

### 2.3 Konsekuensi yang diterima

- Docker Desktop di Windows berjalan di atas WSL2 dan memakai cukup banyak RAM (lihat 11.5).
- Aplikasi bukan satu .exe yang berdiri sendiri; butuh Docker.
- Belajar Rust membuat Fase 0–1 lebih lambat.
- GPU laptop (GTX 1660 Ti, 6 GB, tanpa BF16) membatasi RLVR; eksperimen sungguhan di T4 cloud (bagian 10.6).
- Owner kontrak tidak bisa dirotasi.
- Polyrepo: perubahan lintas repo butuh beberapa PR berurutan (spec → tag → repo pengguna); lebih banyak konfigurasi CI.

---

## 3. Arsitektur

```
Aplikasi Tauri (.exe, jalan lokal)
├── Frontend React + TypeScript (dashboard, chat asisten, approval proposals)
│        │ invoke (IPC)
│        ▼
├── Backend Rust (src-tauri, di zeNitH-FE) — composition root; memakai crate dari zeNitH-BE:
│   ├── domain     ledger-core, ledger-hash, analytics (murni, tanpa I/O)
│   ├── aplikasi   ledger-app: use case (catat event, rekonsiliasi, anchor, asisten AI,
│   │              RAG, backup) + port (trait) yang dibutuhkannya
│   └── adapter    adapter-postgres, adapter-exchanges (Bybit, Binance, CoinGecko),
│                  adapter-hyperevm (alloy), adapter-anthropic, adapter-mlworker,
│                  adapter-secrets (keyring)
│        │
│        ▼
Docker (compose)
├── db         PostgreSQL 18 + pgvector (localhost saja, volume bernama)
└── ml-worker  Python: job terjadwal (forecast, regime, anomali) + endpoint embedding/rerank
               (profil "gpu": ml-trainer untuk fine-tuning/RLVR manual)

Di luar laptop:
├── Kontrak LedgerAnchor v2 di HyperEVM testnet (stream 0 ledger, 1 forecast, 2 eksperimen)
├── Halaman verifikasi statis (GitHub Pages, viem, baca kontrak langsung)
├── Penyimpanan backup terenkripsi (cloud atau homelab)
└── GPU cloud (Colab/Kaggle T4, opsional GPU sewaan) untuk eksperimen RLVR
```

Opsional: MCP server read-only yang mengekspos tool ledger, supaya portofolio bisa ditanyai dari Claude Desktop atau Claude Code.

### 3.1 Topologi repo (4 repo di GitHub)

| Repo | Isi | Toolchain | Artefak rilis | Bergantung pada |
|---|---|---|---|---|
| `zeNitH-FE` | Aplikasi Tauri: React (`apps/desktop/src`) + `src-tauri` tipis sebagai composition root; halaman verifikasi statis (`apps/verify-web`) | TypeScript, Rust (tipis) | installer Windows di GitHub Release; verify-web ke GitHub Pages | crate `zeNitH-BE` (tag), spec dan ABI (vendored) |
| `zeNitH-BE` | Workspace Rust: domain, aplikasi, adapter (3.2); binary `ledger-mcp` (opsional); `infra/` (compose, `.env.example`, panduan `.wslconfig`); `spec/` (dokumen ini, ADR, spesifikasi hashing, test vector, fixture, JSON schema paket bukti, kontrak API ml-worker, matriks kompatibilitas) | Rust | tag SemVer; release asset `test-vectors.json`, `fixtures.tar.gz`, `SHA256SUMS` | image `zeNitH-ML` (tag), ABI (vendored) |
| `zeNitH-ML` | Oracle Python, ml-worker (image), model, `rlvr/`, `experiments/`, notebook, `crypto_analyzer` lama | Python (uv) | image bertag di GHCR | spec (vendored) |
| `zeNitH-CHAIN` | `LedgerAnchor.sol`, test Foundry, script deploy, `deployments/<chainId>.json` | Solidity, Foundry | tag + ABI JSON di GitHub Release | spec (vendored) |

Kenapa `src-tauri` ada di `zeNitH-FE`, bukan di be: struktur standar Tauri memang frontend + `src-tauri` dalam satu project, dan dengan begitu batas antar-repo fe ↔ be adalah API crate Rust (`ledger-app`), yang diperiksa compiler. Tipe TypeScript untuk command di-generate di dalam repo fe yang sama, jadi tidak ada drift lintas repo. `src-tauri` hanya merakit adapter ke use case dan mendaftarkan command; semua logika ada di be.

Aturan lintas repo:

- **`zeNitH-BE/spec/` adalah satu-satunya sumber kontrak antar-repo.** Perubahan yang menyentuh lebih dari satu repo dimulai dari PR ke spec di be, lalu tag be, lalu repo lain menyinkronkan versi itu.
- **Semua dependensi lintas repo dipin**, tidak pernah mengikuti `main`:
  - Rust (fe → be): git dependency dengan `tag`.
    ```toml
    ledger-app = { git = "https://github.com/<user>/zeNitH-BE", tag = "v0.4.0" }
    ```
    Untuk pengembangan lokal lintas repo, override sementara lewat `.cargo/config.toml` yang tidak di-commit:
    ```toml
    [patch."https://github.com/<user>/zeNitH-BE"]
    ledger-app = { path = "../zeNitH-BE/crates/ledger-app" }
    ```
  - Spec (test vector, fixture, schema) di fe, ml, chain: `scripts/sync-spec.sh <tag-be>` mengunduh release asset be, memverifikasi `SHA256SUMS`, dan menulis ke `vendor/spec/` beserta file `VERSION`. Hasilnya saya commit sendiri.
  - ABI kontrak di be dan fe: `scripts/sync-abi.sh <tag-chain>` dengan cara yang sama, ke `vendor/abi/`.
  - Image ml-worker: tag eksplisit di compose, bukan `latest`.
  - Fixture oracle dihasilkan di ml, lalu saya salin lewat PR ke `zeNitH-BE/spec/fixtures/`.
- **Matriks kompatibilitas** di `spec/` mencatat kombinasi versi fe, be, ml, chain yang sudah teruji bersama.
- **Clone berdampingan** dalam satu folder induk, supaya path relatif di atas berlaku dan Claude Code bisa membaca `../zeNitH-BE/spec/` dari repo lain (tambahkan direktori itu ke akses Claude Code, misalnya lewat opsi `--add-dir`):
  ```
  portofolio/
    zeNitH-FE/
    zeNitH-BE/
    zeNitH-ML/
    zeNitH-CHAIN/
  ```
- Catatan nama: di laptop saya folder lokal BE dan ML masih bernama `portofolio-be` dan `portofolio-ml` (dibuat sebelum repo GitHub diberi nama). Path relatif di `CLAUDE.md` tiap repo mengikuti nama folder lokal itu; dokumen ini memakai nama repo GitHub.
- Setiap repo wajib punya: README, LICENSE, `CLAUDE.md` (bagian 16.4), `.claude/settings.json` (bagian 16.3), CI GitHub Actions sejak commit pertama, `.gitignore` yang mencakup `.env`.
- Tidak ada data pribadi di repo mana pun. Fixture dari ledger asli disamarkan dulu.

Struktur `zeNitH-BE`:

```
zeNitH-BE/
  Cargo.toml                 # workspace
  crates/
    ledger-core/             # domain: event, replay, average cost, reversal
    ledger-hash/             # domain: payload kanonik, keccak, Merkle, proof
    analytics/               # domain: metrik risiko
    ledger-app/              # aplikasi: use case + port (trait)
    adapter-postgres/        # sqlx + migrations/
    adapter-exchanges/       # Bybit, Binance, CoinGecko
    adapter-hyperevm/        # alloy
    adapter-anthropic/
    adapter-mlworker/        # klien endpoint embedding/rerank
    adapter-secrets/         # keyring
  bins/
    ledger-mcp/              # opsional
  infra/                     # compose.yaml, .env.example, panduan .wslconfig
  spec/                      # PROJECT_PLAN.md, adr/, hashing.md, test-vectors/, fixtures/, schemas/, mlworker-api.md, compat.md, VERSION
  vendor/abi/                # ABI dari zeNitH-CHAIN
```

Struktur `zeNitH-FE`:

```
zeNitH-FE/
  apps/
    desktop/
      src/                   # React, folder per fitur
      src-tauri/             # composition root + command (tipis)
    verify-web/              # halaman verifikasi statis (viem, hashing TS)
  vendor/spec/               # test vector untuk hashing TS
  vendor/abi/
  scripts/                   # sync-spec.sh, sync-abi.sh
```

### 3.2 Arsitektur kode

**Hexagonal (ports & adapters).** Aturan ketergantungan selalu mengarah ke dalam:

```
adapter (Postgres, exchange, HyperEVM, Anthropic, ml-worker, keyring, Tauri command)
   │ mengimplementasikan / memanggil
   ▼
aplikasi (ledger-app: use case + port/trait)
   │ memakai
   ▼
domain (ledger-core, ledger-hash, analytics: fungsi murni)
```

- Domain tidak tahu database, jaringan, waktu, atau angka acak. Tidak ada `async` di domain.
- Port (trait) didefinisikan di `ledger-app`, di sisi yang membutuhkannya: `LedgerStore`, `StreamStore` (forecast, eksperimen), `PriceSource`, `ExchangeSource`, `ChainAnchor`, `LlmClient`, `Embedder`, `Reranker`, `SecretStore`, `BackupTarget`, `Clock`, `SaltSource`.
- Use case di `ledger-app`: `RecordEvent`, `ReverseEvent`, `GetSummary`, `GetRiskReport`, `Reconcile`, `ApproveProposal`, `RunAnchorCycle(stream)`, `VerifyRecord`, `AskAssistant` (router, cache, tool loop), `IngestDocument`, `SearchKnowledge`, `RunBackup`, `RestoreAndVerify`.
- Composition root (tempat adapter dirakit ke use case) hanya di `zeNitH-FE/apps/desktop/src-tauri` dan binary `ledger-mcp` di be. Tauri command adalah adapter penggerak yang tipis: validasi input, panggil use case, kembalikan DTO.

**Event sourcing + CQRS ringan.** Sisi tulis hanya menambah event lewat use case. Sisi baca (posisi, saldo, PnL, alokasi) adalah proyeksi dari fungsi murni `replay(events) -> PortofolioState`, yaitu fold atas event. Proyeksi boleh di-cache di memori dengan kunci `chain_hash` head, kunci yang sama dengan cache LLM.

**Functional core, imperative shell.** Waktu (`Clock`) dan salt (`SaltSource`) disuntikkan, sehingga test vector dan test deterministik bisa memakai jam dan salt tetap.

**Desain berbasis tipe (Rust).** Buat keadaan ilegal tidak bisa direpresentasikan:

```rust
pub struct Usd(Decimal);
pub struct Qty(Decimal);
pub struct Seq(u64);
pub struct Note(String);   // konstruktor menolak string kosong

pub enum EventKind {
    Buy      { asset: Asset, qty: Qty, price: Usd, fee: Usd },
    Sell     { asset: Asset, qty: Qty, price: Usd, fee: Usd },
    Deposit  { amount: Usd },
    Withdraw { amount: Usd },
    Loss     { amount: Usd, note: Note },
    Profit   { amount: Usd, note: Note },
    Reversal { target: Seq, note: Note },
}
```

LOSS tanpa catatan tidak bisa dibuat sama sekali, dan setiap `match` atas `EventKind` dipaksa compiler menangani semua varian. Kolom nullable di Postgres dipetakan ke enum ini hanya di `adapter-postgres` ("parse, don't validate").

**Error.** `thiserror` (error bertipe) di library; `anyhow` hanya di composition root. `unwrap`/`expect` dilarang di luar test lewat lint `clippy::unwrap_used` dan `clippy::expect_used`.

**Observability.** `tracing` dengan span per use case; tidak ada secret atau nominal mentah di log level info ke atas.

**Testing per lapisan.**

| Lapisan | Jenis test |
|---|---|
| Domain | Unit, property test (`proptest`) untuk invariant, differential test terhadap `fixtures/`, test vector hashing |
| Aplikasi | Test use case dengan adapter palsu di memori (fake) untuk setiap port |
| Adapter | Integration test dengan Postgres sungguhan di container; klien HTTP diuji terhadap respons rekaman; adapter HyperEVM diuji terhadap node EVM lokal dengan precompile di-mock |
| Kontrak | Foundry (unit, fuzz) + Slither |
| Ujung ke ujung | Sedikit skenario di `zeNitH-FE` (catat event → replay → anchor ke node lokal → verifikasi) |

**Frontend (React).** Folder per fitur (`summary`, `events`, `risk`, `assistant`, `proposals`, `verify`, `settings`). UI tidak mengandung logika bisnis, hanya presentasi dan format angka. Pemanggilan `invoke` dibungkus TanStack Query. Tipe TypeScript untuk command di-generate dari signature Rust (misalnya dengan tauri-specta) supaya tidak terjadi drift tipe antara frontend dan backend.

**Python (`zeNitH-ML`).** Layout `src/` sebagai package; lingkungan dikunci dengan uv; `ruff` + type checker; pytest. Modul dipisah: `data`, `features`, `models`, `evaluation`, `pipelines`, `serving` (ml-worker), `rlvr`. Semua model wajib dievaluasi lewat **satu harness walk-forward bersama**, sehingga leakage dicegah oleh struktur kode, bukan oleh disiplin per eksperimen. Model memakai antarmuka yang seragam (`fit`, `predict`, metadata untuk `model_runs`). Training dan serving tidak saling impor.

**Kontrak (`zeNitH-CHAIN`).** Layout Foundry standar (`src/`, `test/`, `script/`); alamat hasil deploy dicatat di `deployments/<chainId>.json`; Slither di CI.

**ADR.** Decision log di bagian 2 dipindahkan menjadi Architecture Decision Records di `zeNitH-BE/spec/adr/NNNN-judul.md`. Keputusan baru selalu ditulis sebagai ADR baru; ADR lama tidak diedit, hanya ditandai "digantikan oleh".

---

## 4. Model data (PostgreSQL)

### 4.1 Prinsip

- Tabel yang di-anchor (`events`, `forecasts`, `experiment_records`) hanya boleh INSERT. UPDATE, DELETE, TRUNCATE ditolak trigger. Trigger adalah pagar terhadap bug; perlindungan terhadap pemilik akses superuser adalah anchoring.
- Leg USDT dari BUY/SELL diturunkan saat replay, bukan event terpisah.
- `seq` gapless per stream, ditentukan aplikasi di dalam transaksi yang memegang `pg_advisory_xact_lock` (satu lock per stream).
- Koreksi ledger = `REVERSAL` + event baru. Satu event hanya bisa di-reverse sekali. REVERSAL tidak bisa di-reverse.
- Presisi mengikuti `rust_decimal` (maks 28 digit signifikan): kuantitas `NUMERIC(28,18)`, USD `NUMERIC(28,8)`.
- Aturan hitung replay (acuan: oracle Python `crypto_analyzer/oracle/ledger.py` di zeNitH-ML):
  - `amount_usd` BUY/SELL = `quantity × price_usd`. Setiap nilai USD dibulatkan half-even ke 8 desimal dari hasil hitung eksak, sekali per nilai.
  - Fee langsung menjadi realized PnL negatif dan tidak masuk cost basis. BUY: kas − (amount + fee). SELL: kas + (amount − fee).
  - Posisi menyimpan (quantity, cost), bukan harga rata-rata. Cost yang dilepas saat SELL = `cost × qty_jual / qty_pegang` (eksak, lalu dibulatkan); jual habis melepas seluruh cost.
  - DEPOSIT, WITHDRAW, LOSS, PROFIT hanya dalam USD (kas). REVERSAL membuat event sasarannya dianggap tidak pernah terjadi saat replay; REVERSAL yang membuat riwayat mustahil ditolak.
  - Invariant eksak: kas + jumlah cost posisi = modal disetor + realized PnL.
- Semua akses database lewat trait `LedgerStore`.

### 4.2 Ledger (stream 0)

```sql
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TYPE event_type AS ENUM
  ('BUY','SELL','DEPOSIT','WITHDRAW','LOSS','PROFIT','REVERSAL');

CREATE TABLE events (
  seq           BIGINT PRIMARY KEY,                 -- mulai dari 1, gapless
  event_id      UUID NOT NULL UNIQUE,
  type          event_type NOT NULL,
  occurred_at   TIMESTAMPTZ NOT NULL,
  recorded_at   TIMESTAMPTZ NOT NULL,
  asset         TEXT,
  quantity      NUMERIC(28,18),
  price_usd     NUMERIC(28,8),
  amount_usd    NUMERIC(28,8) NOT NULL,
  fee_usd       NUMERIC(28,8) NOT NULL DEFAULT 0,
  source        TEXT NOT NULL,                      -- 'manual' | 'bybit' | 'import:<file>' | 'legacy'
  note          TEXT,                               -- wajib untuk LOSS, PROFIT, REVERSAL
  reverses_seq  BIGINT REFERENCES events(seq),
  hash_version  SMALLINT NOT NULL DEFAULT 1,
  salt          BYTEA NOT NULL CHECK (octet_length(salt) = 32),
  leaf_hash     BYTEA NOT NULL CHECK (octet_length(leaf_hash) = 32),
  chain_hash    BYTEA NOT NULL CHECK (octet_length(chain_hash) = 32),
  CHECK ((type = 'REVERSAL') = (reverses_seq IS NOT NULL)),
  CHECK (type NOT IN ('LOSS','PROFIT','REVERSAL') OR note IS NOT NULL)
);

CREATE UNIQUE INDEX events_reversed_once ON events(reverses_seq)
  WHERE reverses_seq IS NOT NULL;

CREATE FUNCTION forbid_mutation() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION '% is append-only', TG_TABLE_NAME;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER events_no_update_delete BEFORE UPDATE OR DELETE ON events
  FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER events_no_truncate BEFORE TRUNCATE ON events
  FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
```

### 4.3 Forecast (stream 1) dan eksperimen (stream 2)

```sql
CREATE TABLE forecasts (
  seq           BIGINT PRIMARY KEY,                 -- seq stream 1
  forecast_id   UUID NOT NULL UNIQUE,
  created_at    TIMESTAMPTZ NOT NULL,
  model_run_id  UUID NOT NULL,                      -- -> model_runs
  asset         TEXT NOT NULL,
  target        TEXT NOT NULL,                      -- 'rv_1d' | 'var95_1d' | 'regime' | ...
  value         TEXT NOT NULL,                      -- string desimal skala tetap 12, atau label regime
  valid_from    TIMESTAMPTZ NOT NULL,               -- awal periode yang diramal
  valid_to      TIMESTAMPTZ NOT NULL,
  hash_version  SMALLINT NOT NULL DEFAULT 1,
  salt          BYTEA NOT NULL CHECK (octet_length(salt) = 32),
  leaf_hash     BYTEA NOT NULL,
  chain_hash    BYTEA NOT NULL,
  CHECK (valid_from < valid_to)
);

CREATE TABLE experiment_records (
  seq            BIGINT PRIMARY KEY,                -- seq stream 2
  record_id      UUID NOT NULL UNIQUE,
  created_at     TIMESTAMPTZ NOT NULL,
  experiment_id  TEXT NOT NULL,                     -- misal 'rlvr-taskB-001', 'r2-direction-001'
  kind           TEXT NOT NULL CHECK (kind IN ('preregistration','result','amendment')),
  protocol_hash  BYTEA NOT NULL,                    -- hash dokumen protokol evaluasi
  testset_hash   BYTEA,                             -- hash test set (atau seed generatornya)
  git_commit     TEXT NOT NULL,
  note           TEXT NOT NULL,
  hash_version   SMALLINT NOT NULL DEFAULT 1,
  salt           BYTEA NOT NULL CHECK (octet_length(salt) = 32),
  leaf_hash      BYTEA NOT NULL,
  chain_hash     BYTEA NOT NULL
);
-- trigger append-only yang sama dipasang di kedua tabel
```

### 4.4 Anchor

```sql
CREATE TYPE anchor_status AS ENUM ('PENDING','SUBMITTED','CONFIRMED','FAILED');

CREATE TABLE anchors (
  stream        SMALLINT NOT NULL CHECK (stream IN (0,1,2)),
  batch_id      BIGINT NOT NULL,                    -- mulai dari 1 per stream
  from_seq      BIGINT NOT NULL,
  to_seq        BIGINT NOT NULL,
  merkle_root   BYTEA NOT NULL,
  head_hash     BYTEA NOT NULL,
  chain_id      BIGINT NOT NULL,                    -- 998 = HyperEVM testnet
  contract      TEXT NOT NULL,
  tx_hash       TEXT,
  block_number  BIGINT,                             -- urutan kebenaran
  block_time    TIMESTAMPTZ,                        -- informasi saja
  status        anchor_status NOT NULL,
  error         TEXT,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (stream, batch_id),
  CHECK (from_seq <= to_seq)
);

CREATE TABLE anchor_prices (                         -- cache dari event PriceSnapshot
  stream        SMALLINT NOT NULL,
  batch_id      BIGINT NOT NULL,
  perp_index    INTEGER NOT NULL,
  raw_oracle_px BIGINT,                              -- NULL bila snapshot gagal
  PRIMARY KEY (stream, batch_id, perp_index)
);
```

### 4.5 Data pasar, ML, AI, RAG

```sql
CREATE TABLE prices_1h (                             -- kline 1 jam (Binance), untuk HAR-RV & model
  asset TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL,
  open NUMERIC(28,8), high NUMERIC(28,8), low NUMERIC(28,8), close NUMERIC(28,8),
  volume NUMERIC(38,8), source TEXT NOT NULL,
  PRIMARY KEY (asset, ts)
);

CREATE TABLE model_runs (
  run_id        UUID PRIMARY KEY,
  task          TEXT NOT NULL,                       -- 'vol', 'var', 'regime', 'anomaly', 'rlvr', ...
  model         TEXT NOT NULL,                       -- 'ewma', 'garch11', 'har', 'lgbm', 'kronos-small', ...
  params        JSONB NOT NULL,
  data_snapshot BYTEA NOT NULL,                      -- hash snapshot data latih (head ledger + hash harga)
  git_commit    TEXT NOT NULL,
  metrics       JSONB,                               -- metrik out-of-sample
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE anomalies (
  id UUID PRIMARY KEY, seq BIGINT REFERENCES events(seq), model_run_id UUID NOT NULL,
  score DOUBLE PRECISION NOT NULL, reason TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE proposals (                             -- draft event dari AI, menunggu approval
  id UUID PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  draft JSONB NOT NULL, rationale TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('PENDING','APPROVED','REJECTED')),
  resulting_seq BIGINT REFERENCES events(seq)
);

CREATE TABLE exchange_fills (                         -- data mentah exchange, append-only
  id TEXT PRIMARY KEY, source TEXT NOT NULL, raw JSONB NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL, imported_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE llm_cache (
  key           BYTEA PRIMARY KEY,                   -- H(intent, params, data_version)
  intent        TEXT NOT NULL, params JSONB NOT NULL, data_version BYTEA NOT NULL,
  model         TEXT NOT NULL, answer JSONB NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE llm_calls (
  id UUID PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  model TEXT NOT NULL, effort TEXT, cache_hit BOOLEAN NOT NULL,
  input_tokens INT, output_tokens INT, cache_read_tokens INT, cache_write_tokens INT,
  latency_ms INT
);

CREATE TABLE documents (
  doc_id UUID PRIMARY KEY, title TEXT NOT NULL,
  doc_type TEXT NOT NULL,                            -- 'thesis' | 'journal' | 'philosophy' | 'research' | 'ai_analysis'
  asset TEXT, written_at TIMESTAMPTZ NOT NULL,       -- dipakai filter waktu (anti-lookahead)
  source_path TEXT, content_hash BYTEA NOT NULL
);

CREATE TABLE chunks (
  chunk_id UUID PRIMARY KEY, doc_id UUID NOT NULL REFERENCES documents(doc_id),
  ord INT NOT NULL, content TEXT NOT NULL, context_prefix TEXT,   -- contextual retrieval
  embedding vector(1024),                            -- dimensi mengikuti model embedding terpilih
  tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', coalesce(context_prefix,'') || ' ' || content)) STORED
);
CREATE INDEX chunks_embedding_hnsw ON chunks USING hnsw (embedding vector_cosine_ops);
CREATE INDEX chunks_tsv_gin ON chunks USING gin (tsv);
```

Catatan: konfigurasi full-text `'simple'` dipilih karena catatan bercampur Indonesia dan Inggris. Evaluasi konfigurasi lain bila recall leksikal kurang.

### 4.6 Migrasi data lama

- Impor riwayat lama sebagai event `source='legacy'`, termasuk baseline era lama sebagai DEPOSIT legacy.
- Rekomendasi: #194 (LOSS, kelebihan catat) dimigrasikan apa adanya, lalu dikoreksi dengan REVERSAL + LOSS bernilai benar. (Keputusan akhir di tangan saya.)
- Done: replay dari `events` identik (sampai sen) dengan sistem lama.

---

## 5. Spesifikasi hashing

Fungsi hash: `keccak256`. Implementasi yang harus identik byte-per-byte terhadap test vector yang sama di `zeNitH-BE/spec/test-vectors/`:
Rust (`zeNitH-BE`, crate `ledger-hash`, sumber kebenaran), Python (`zeNitH-ML`: pembanding + ml-worker + RLVR), TypeScript (`zeNitH-FE/apps/verify-web`), dan Solidity (`zeNitH-CHAIN`, hanya penggabungan node Merkle lewat `verifyLeaf`).

### 5.1 Aturan umum (semua stream)

```
leaf_hash_n  = keccak256(0x00 || salt_n || canonical_payload_n)
chain_hash_0 = 32 byte nol (genesis, per stream)
chain_hash_n = keccak256(chain_hash_{n-1} || leaf_hash_n)
node         = keccak256(0x01 || left || right)
```

- Canonical payload: JSON UTF-8, key diurutkan, tanpa spasi, non-ASCII tidak di-escape, field kosong ditulis `null`.
- Timestamp UTC, format tetap `YYYY-MM-DDTHH:MM:SS.ffffffZ`.
- Decimal sebagai string skala tetap, tanpa `-0`.
- `seq` selalu ikut di-hash.
- Salt 32 byte acak per record.
- Merkle posisional; node ganjil dinaikkan apa adanya (tidak diduplikasi); batch satu record: root = leaf.
- Proof: daftar hash saudara + bitmask arah (bit i = 1 bila saudara ke-i berada di kiri). Level tanpa saudara (node dinaikkan) tidak menghasilkan elemen proof.
- `head_hash` batch = `chain_hash` pada `to_seq` di stream itu.
- Test vector wajib mencakup teks non-ASCII, tanda kutip, backslash, newline, batch berukuran 1, 2, 3, dan 5 (kasus node ganjil).

### 5.2 Stream 0 — ledger (v1, beku setelah Fase 1)

Field: `v`, `seq`, `event_id`, `type`, `occurred_at`, `recorded_at`, `asset`, `quantity` (18 desimal), `price_usd`, `amount_usd`, `fee_usd` (8 desimal), `source`, `note`, `reverses_seq`.

### 5.3 Stream 1 — forecast (v1, beku setelah Fase 7)

Field: `v`, `stream` (=1), `seq`, `forecast_id`, `created_at`, `model_run_id`, `asset`, `target`, `value` (skala tetap 12 desimal atau label), `valid_from`, `valid_to`.

### 5.4 Stream 2 — eksperimen (v1, beku saat pre-registration pertama)

Field: `v`, `stream` (=2), `seq`, `record_id`, `created_at`, `experiment_id`, `kind`, `protocol_hash` (hex), `testset_hash` (hex atau null), `git_commit`, `note`.

Field `stream` ada di payload stream 1 dan 2 supaya leaf dari stream berbeda tidak pernah identik. Stream 0 tidak memuatnya karena spesifikasinya dibekukan lebih dulu; pemisahannya dijamin kontrak (anchor disimpan per stream).

Referensi algoritma Merkle (Python):

```python
def merkle_root(leaves: list[bytes]) -> bytes:
    level = leaves
    while len(level) > 1:
        nxt = [keccak(b"\x01" + level[i] + level[i + 1])
               for i in range(0, len(level) - 1, 2)]
        if len(level) % 2 == 1:
            nxt.append(level[-1])          # promote, bukan duplikasi
        level = nxt
    return level[0]
```

---

## 6. Blockchain: HyperEVM dan kontrak LedgerAnchor v2

### 6.1 Konsep (ringkas)

- Chain adalah saksi, bukan satpam: perubahan setelah anchor pasti terdeteksi, bukan dicegah.
- Merkle root: satu sidik jari per batch, bukti per record tanpa membuka record lain.
- Hash chain: menjaga riwayat lama dari pengubahan, penghapusan, penyisipan.
- Jendela kerentanan: record yang belum di-anchor tidak terlindungi. Untuk ledger, saksi independennya data exchange. Untuk forecast, jendela harus nol: forecast di-anchor segera setelah dibuat (6.4).
- Chain menjamin catatan tidak diubah, bukan catatan benar. Chain bukan backup.

### 6.2 Fakta jaringan yang memengaruhi desain

- Hyperliquid = satu L1 (konsensus HyperBFT) dengan dua lingkungan eksekusi: HyperCore (order book on-chain) dan HyperEVM (EVM). HyperEVM bukan chain terpisah; kontrak bisa membaca state HyperCore lewat precompile.
- Testnet: chain ID 998, RPC publik `https://rpc.hyperliquid-testnet.xyz/evm`, explorer testnet.purrsec.com. Mainnet: chain ID 999.
- Gas token HYPE (18 desimal), EVM Cancun tanpa blobs, fee EIP-1559 (base dan priority fee dibakar).
- RPC resmi hanya HTTP, tanpa WebSocket → scheduler melakukan polling untuk receipt.
- RPC publik testnet dibatasi sekitar 100 request/menit → hemat request, backoff.
- Dual-block: blok kecil (sekitar 1 detik, 3M gas) dan blok besar (sekitar 1 menit, 30M gas). Kontrak kita muat di blok kecil. Blok besar bisa ber-timestamp sama dengan blok kecil di sebelahnya → **kunci urutan adalah `block_number`, bukan timestamp**.
- `eth_getLogs` dibatasi sekitar 50 blok per query → baca mapping lewat `eth_call`; log hanya dibaca di blok spesifik yang nomornya sudah diketahui.
- Read precompile di 0x…0800 dst. `oraclePx` di `0x0000000000000000000000000000000000000807`, input `abi.encode(uint32 index)` tanpa selector, output `uint64` mentah. Harga perps = mentah / 10^(6 − szDecimals).
- Indeks aset perps di testnet berbeda dengan mainnet, dan oracle testnet belum tentu mencerminkan pasar sungguhan. Daftar indeks snapshot harus dari konfigurasi, tidak di-hardcode.
- HyperEVM masih berstatus alpha; testnet bisa di-reset. Semua angka di bagian ini diverifikasi ulang sebelum dipakai (cek `gasLimit` blok terbaru, dokumentasi resmi).

### 6.3 Kontrak

```solidity
// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

contract LedgerAnchor {
    struct Anchor {
        uint64 fromSeq;
        uint64 toSeq;
        bytes32 merkleRoot;
        bytes32 headHash;
        uint64 timestamp;
        uint64 blockNumber;
    }

    struct StreamState {
        uint64 lastBatchId;   // 0 = belum ada anchor di stream ini
        uint64 lastToSeq;     // 0 = belum ada record ter-anchor
    }

    address constant ORACLE_PX = 0x0000000000000000000000000000000000000807;
    uint8 constant MAX_STREAM = 2;           // 0 ledger, 1 forecast, 2 eksperimen
    uint256 constant MAX_PROOF_LEN = 64;
    uint256 constant MAX_PRICE_ASSETS = 16;

    address public immutable owner;
    mapping(uint8 => StreamState) public streams;
    mapping(uint8 => mapping(uint64 => Anchor)) public anchors;

    event Anchored(uint8 indexed stream, uint64 indexed batchId, uint64 fromSeq, uint64 toSeq,
                   bytes32 merkleRoot, bytes32 headHash, uint64 timestamp);
    event PriceSnapshot(uint8 indexed stream, uint64 indexed batchId, uint32 perpIndex, uint64 rawOraclePx);
    event PriceSnapshotFailed(uint8 indexed stream, uint64 indexed batchId, uint32 perpIndex);

    error NotOwner();
    error UnknownStream();
    error BadBatchId();
    error BadRange();
    error TooManyAssets();
    error ProofTooLong();

    constructor() { owner = msg.sender; }

    function anchor(uint8 stream, uint64 batchId, uint64 fromSeq, uint64 toSeq,
                    bytes32 merkleRoot, bytes32 headHash,
                    uint32[] calldata perpIndices) external {
        if (msg.sender != owner) revert NotOwner();
        if (stream > MAX_STREAM) revert UnknownStream();
        if (perpIndices.length > MAX_PRICE_ASSETS) revert TooManyAssets();

        StreamState storage s = streams[stream];
        if (batchId != s.lastBatchId + 1) revert BadBatchId();
        if (fromSeq != s.lastToSeq + 1 || toSeq < fromSeq) revert BadRange();

        uint64 ts = uint64(block.timestamp);
        anchors[stream][batchId] =
            Anchor(fromSeq, toSeq, merkleRoot, headHash, ts, uint64(block.number));
        s.lastBatchId = batchId;
        s.lastToSeq = toSeq;
        emit Anchored(stream, batchId, fromSeq, toSeq, merkleRoot, headHash, ts);

        // Snapshot harga bersifat opsional: kegagalan tidak boleh menggagalkan anchor.
        for (uint256 i = 0; i < perpIndices.length; i++) {
            (bool ok, bytes memory out) = ORACLE_PX.staticcall(abi.encode(perpIndices[i]));
            if (ok && out.length == 32) {
                emit PriceSnapshot(stream, batchId, perpIndices[i], abi.decode(out, (uint64)));
            } else {
                emit PriceSnapshotFailed(stream, batchId, perpIndices[i]);
            }
        }
    }

    /// Membuktikan leaf_hash termasuk dalam batch. Leaf dihitung off-chain dari payload + salt.
    function verifyLeaf(uint8 stream, uint64 batchId, bytes32 leaf,
                        bytes32[] calldata proof, uint256 siblingOnLeft)
        external view returns (bool)
    {
        if (proof.length > MAX_PROOF_LEN) revert ProofTooLong();
        bytes32 h = leaf;
        for (uint256 i = 0; i < proof.length; i++) {
            if ((siblingOnLeft >> i) & 1 == 1) {
                h = keccak256(abi.encodePacked(bytes1(0x01), proof[i], h));
            } else {
                h = keccak256(abi.encodePacked(bytes1(0x01), h, proof[i]));
            }
        }
        Anchor storage a = anchors[stream][batchId];
        return a.toSeq != 0 && h == a.merkleRoot;
    }
}
```

Test Foundry wajib mencakup: hanya owner; stream tidak dikenal ditolak; batch berurutan dan rentang bersambung per stream (stream independen satu sama lain); event ter-emit; `verifyLeaf` lolos untuk semua test vector dari spec be (di-vendor ke `vendor/spec/`, dihitung oleh Rust) dan gagal untuk leaf/proof/arah yang diubah satu bit; snapshot harga gagal tidak menggagalkan anchor (precompile di-mock dengan `vm.etch` atau `vm.mockCall`).

Verifikasi source code kontrak di explorer setelah deploy.

### 6.4 Anchor scheduler (di dalam aplikasi)

Background task `tokio` selama aplikasi terbuka, satu advisory lock per stream.

Pemicu per stream:
- **Stream 0 (ledger)**: hybrid. Event tertua belum di-anchor ≥ 24 jam (catch-up otomatis saat aplikasi dibuka), jumlah ≥ N, atau manual.
- **Stream 1 (forecast)**: segera setelah ml-worker menulis forecast baru. Aturan validitas: forecast hanya masuk track record bila `block_time` anchor-nya < `valid_from`. Forecast yang terlambat di-anchor tetap tersimpan tapi ditandai tidak memenuhi syarat.
- **Stream 2 (eksperimen)**: manual, misalnya saat pre-registration sebelum training.

Langkah per siklus:
1. Ambil advisory lock stream.
2. Baca `streams(stream)` dan `anchors(stream, lastBatchId)` dari kontrak.
3. Sinkronkan tabel `anchors` dengan chain (idempotent bila tx sukses tapi DB belum ter-update).
4. **Pre-anchor check**: hitung ulang seluruh hash chain stream dari payload + salt; cocokkan dengan kolom hash tersimpan dan dengan `headHash` on-chain. Tidak cocok → berhenti, alarm di aplikasi.
5. Ambil record `seq > lastToSeq`, hitung Merkle root dan head.
6. Tulis `anchors` (PENDING) → kirim tx via `alloy` dengan `perpIndices` dari konfigurasi (SUBMITTED) → polling receipt (CONFIRMED + `block_number`). Simpan event `PriceSnapshot` dari receipt ke `anchor_prices`. Gagal → FAILED, retry dengan batch_id sama.

### 6.5 Verifikasi

- `verify_history(stream)`: hitung ulang hash chain, bandingkan head dengan anchor terbaru.
- `verify_record(stream, seq)`: paket bukti JSON (payload kanonik, salt, proof, bitmask, stream, batch_id).
- Tiga jalur verifikasi paket bukti, dari yang paling tidak bergantung pada saya:
  1. `eth_call` ke `verifyLeaf` di kontrak (setelah menghitung leaf dari payload + salt).
  2. Halaman verifikasi statis (`zeNitH-FE/apps/verify-web`) yang menghitung leaf dan root di browser lalu membaca `anchors(stream, batchId)`.
  3. Aplikasi desktop.
- Verifikasi forecast menambahkan cek `block_time < valid_from`.
- Snapshot harga sebuah anchor dibaca dari log di `block_number` yang tersimpan (satu blok, aman dari batas `eth_getLogs`).

---

## 7. LLM

### 7.1 Model

- Default analisis: `claude-sonnet-5-5`, `output_config.effort = "high"` ditulis eksplisit.
- Tugas murah (canonicalization pertanyaan, contextual prefix RAG, klasifikasi): `claude-haiku-5-5`.
- Model string dan parameter diverifikasi di dokumentasi API sebelum implementasi.

### 7.2 Lapisan hemat token

1. **Tanpa LLM**: pertanyaan yang setara query dashboard (saldo, posisi) dijawab langsung oleh fungsi.
2. **Cache berbasis maksud**: Haiku mengubah pertanyaan menjadi `{intent, params}` terstruktur. Kunci cache = `H(intent, params, data_version)`, dengan `data_version` = `chain_hash` event terakhir + ID snapshot harga. Ledger berubah → kunci berubah → jawaban lama tidak pernah tersaji untuk data baru. Hit → tampilkan jawaban cache dengan label "dari cache".
3. **Prompt caching**: system prompt, definisi tool, dan dokumen filosofi investasi diletakkan di awal dan di-cache. Yang berubah di akhir. Cek minimum token yang bisa di-cache untuk model yang dipakai.
4. **Panggilan Sonnet** dengan hasil tool ringkas (angka kunci, bukan tabel mentah).
5. **Batch API** untuk pekerjaan tidak mendesak (narasi laporan bulanan).

Setiap panggilan dicatat di `llm_calls`; dashboard internal menampilkan hit rate dan token yang dihemat.

### 7.3 Aturan keras

- LLM tidak pernah menghitung angka sendiri; semua angka dari hasil tool.
- LLM tidak pernah menulis ke `events`; hanya ke `proposals`, yang wajib saya approve.
- Jawaban yang memuat angka menyebutkan tool sumbernya. Jawaban yang memakai RAG menyebutkan chunk/dokumen sumbernya.

### 7.4 Tool

- `get_positions()`, `get_summary()`, `get_risk_report(window_days)`, `get_events(filter)`
- `get_reconciliation_diff(range)`, `simulate_rebalance(changes)`
- `get_forecasts(asset, target, range)`, `get_regime(range)`, `get_anomalies(range)`
- `search_knowledge(query, filters)` (RAG, bagian 8)
- `propose_events(drafts)` → `proposals` saja

### 7.5 Fitur

1. Rekonsiliasi berbantuan AI (pencocokan deterministik dulu, LLM menjelaskan sisa dan menyusun draft). Kasus nyata pertama: selisih USDT yang belum terjelaskan (bagian 15).
2. Asisten analisis ("kenapa Sharpe turun?", "bagaimana kalau SUI kupotong setengah?").
3. Kritik keputusan berdasarkan filosofi investasi saya sendiri (lewat RAG).
4. Impor dari screenshot/CSV dengan structured output → `proposals`.

Evaluasi: kasus rekonsiliasi buatan dengan jawaban diketahui; LLM-as-judge untuk kualitas penjelasan, diuji silang dengan kasus berlabel.

---

## 8. RAG

### 8.1 Korpus

- Tesis investasi per aset dan jurnal keputusan.
- Filosofi investasi (isi `CLAUDE.md`).
- Dokumen riset aset yang dipegang (tokenomics, jadwal unlock, whitepaper, dokumentasi Hyperliquid).
- Temuan rekonsiliasi dan analisis AI sebelumnya (bertanggal).

### 8.2 Pipeline

1. Chunking berdasarkan struktur dokumen (heading, paragraf), beberapa ratus token per chunk.
2. Contextual retrieval: Haiku membuat `context_prefix` singkat per chunk, dengan prompt caching atas dokumen utuh.
3. Embedding dengan model multilingual lokal (data pribadi tidak keluar laptop), dijalankan `ml-worker` dan diekspos sebagai endpoint internal `127.0.0.1`. Kandidat dievaluasi dulu (misalnya BGE-M3, 1024 dimensi). Model yang sama untuk indexing dan query.
4. Hybrid search: pgvector (cosine) + full-text Postgres, digabung Reciprocal Rank Fusion: skor(d) = Σ 1/(k + rank_i(d)), k ≈ 60.
5. Rerank: ambil sekitar 20 kandidat, rerank dengan cross-encoder lokal, kirim 3–5 ke LLM.
6. Agentic: retrieval sebagai tool `search_knowledge`; LLM memutuskan kapan mencari. Filter metadata (aset, jenis dokumen, tanggal). **Filter waktu anti-lookahead**: saat menilai keputusan pada tanggal T, hanya dokumen dengan `written_at` ≤ T yang boleh dipakai.

### 8.3 Evaluasi

- Set evaluasi ~30 pertanyaan dengan chunk relevan yang dilabeli manual: recall@5, MRR; groundedness jawaban.
- Ablasi: tanpa contextual prefix, tanpa full-text, tanpa reranker.
- **Eksperimen pembanding long context**: seluruh korpus di konteks (dengan prompt caching) vs RAG. Untuk korpus kecil, long context bisa menang; hasilnya didokumentasikan apa adanya.

---

## 9. Machine learning dan deep learning

### 9.1 Prinsip

- Prediksi risiko (volatilitas, VaR, regime, kovarians) dan anomali proses, bukan arah harga.
- Selalu mulai dari baseline klasik; model lebih kompleks hanya dipakai bila menang out-of-sample secara statistik.
- Walk-forward validation. Data per jam (kline 1 jam) dipakai untuk realized variance dan untuk memperbesar sampel.
- Setiap run tercatat di `model_runs` (params, metrik, commit, hash snapshot data).

### 9.2 Peta tugas

| Tugas | Baseline | ML | DL / foundation model | Evaluasi |
|---|---|---|---|---|
| Volatilitas (1 hari, 7 hari) | EWMA (λ = 0,94), GARCH(1,1), HAR-RV | LightGBM dengan fitur HAR | LSTM/TCN; TimesFM-2.5, Chronos-2, Moirai-2, Kronos (zero-shot lalu fine-tune) | QLIKE, regresi Mincer-Zarnowitz, uji Diebold-Mariano |
| VaR terkalibrasi | Historical, parametrik dari forecast vol | Quantile regression | dibungkus Adaptive Conformal Inference | Uji Kupiec dan Christoffersen |
| Regime | Ambang volatilitas | Gaussian HMM (2–3 state) | — | Stabilitas state, interpretasi manual |
| Kovarians | Sample covariance | Ledoit-Wolf shrinkage | — | Varians portofolio out-of-sample |
| Anomali transaksi | Aturan | Isolation Forest | Autoencoder (opsional) | Precision/recall pada anomali yang disuntikkan |

Rumus kunci (untuk dokumentasi dan test):

- EWMA: σ²ₜ = λσ²ₜ₋₁ + (1 − λ)r²ₜ₋₁
- GARCH(1,1): σ²ₜ = ω + αr²ₜ₋₁ + βσ²ₜ₋₁
- Realized variance harian dari return per jam: RVₜ = Σᵢ₌₁²⁴ r²ₜ,ᵢ
- HAR-RV: RVₜ₊₁ = β₀ + β_d RVₜ + β_w RVₜ⁽ʷ⁾ + β_m RVₜ⁽ᵐ⁾ + ε (rata-rata 7 dan 30 hari)
- QLIKE(RV, F) = RV/F − ln(RV/F) − 1
- ACI: αₜ₊₁ = αₜ + γ(α − errₜ), errₜ = 1 bila VaR dilanggar

### 9.3 Alur ke produk

- `ml-worker` menjalankan job harian: tarik kline 1 jam → hitung RV → forecast volatilitas → VaR terkalibrasi → regime → skor anomali.
- Forecast ditulis ke `forecasts` (stream 1) dan langsung di-anchor (6.4).
- Laporan risiko di aplikasi memakai forecast terbaru; dashboard menampilkan track record forecast yang terverifikasi (forecast vs realisasi, hanya yang lolos aturan `block_time < valid_from`).

### 9.4 Komputasi

- Semua baseline, LightGBM, HMM, Isolation Forest, Ledoit-Wolf: CPU.
- Inference foundation model varian kecil: muat di GTX 1660 Ti (6 GB); untuk sekitar 10 aset harian juga wajar di CPU.
- `ml-worker` default CPU. GPU hanya lewat profil `gpu` (`ml-trainer`) untuk fine-tuning manual.

---

## 10. Jalur riset

### 10.1 R1 — RLVR (opsional, setelah Fase 4)

Konsep: policy = LLM kecil; reward dari verifier program, bukan reward model. Algoritma GRPO: untuk setiap soal sampel G jawaban, advantage Aᵢ = (rᵢ − mean(r)) / (std(r) + ε), update dengan rasio ter-clip dan penalti KL terhadap model referensi.

Pelajaran desain yang wajib diterapkan:
- Grup dengan reward seragam (semua benar atau semua salah) tidak memberi sinyal → atur kesulitan soal agar tingkat keberhasilan model sekitar 20–80%, naikkan bertahap (curriculum).
- RLVR terutama mempertajam distribusi model dasar, bukan menambah kemampuan baru (pass@1 naik, pass@k besar bisa turun) → ukur pass@k model dasar sebelum training sebagai syarat masuk; laporkan pass@1 dan pass@k sesudahnya.
- Reward hacking: jawaban wajib tepat satu dalam JSON berskema ketat; parser ketat (format salah = 0); generator memvariasikan struktur soal supaya jalan pintas tidak berlaku; reward biner dulu; baca sampel output secara berkala, jangan hanya kurva reward.

Tugas:
- **Tugas A (pemanasan)**: hitung average entry, realized PnL, saldo USDT dari daftar event. Verifier: Python oracle (tervalidasi terhadap core Rust). Hanya untuk memahami dinamika training; di produk LLM tetap tidak menghitung.
- **Tugas B (inti)**: diagnosis rekonsiliasi. Generator membuat ledger + data exchange sintetis dan menyuntikkan satu kesalahan berjenis diketahui (leg USDT hilang, hasil jual tidak tercatat, nominal LOSS salah, transaksi ganda, fee tidak tercatat). Jawaban: event mana + jenis kesalahan. Verifier: kunci dari generator.

Data: split berdasarkan seed; test out-of-distribution (soal lebih panjang dari training); test realistis dari riwayat asli yang disamarkan.

Pembanding:

| Konfigurasi | Pertanyaan |
|---|---|
| Model dasar zero-shot (termasuk pass@k) | Kemampuan awal |
| SFT dengan jejak penyelesaian dari generator | Hasil dari meniru |
| RLVR langsung | Hasil dari RL saja |
| SFT lalu RLVR | Apakah kombinasi lebih baik |
| Sonnet 5.5 + tool | Acuan atas |

Metrik: pass@1, pass@k, akurasi per tingkat kesulitan, tingkat kesalahan format, panjang respons, KL.

Pre-registration: sebelum training, hash protokol evaluasi dan test set dicatat di `experiment_records` (kind `preregistration`) dan di-anchor ke stream 2.

Pemakaian di produk (bila hasilnya layak): model lokal mengusulkan diagnosis → engine deterministik memverifikasi sebelum ditampilkan (generate-then-verify). Sonnet 5.5 + tool tetap jalur utama.

### 10.2 Hardware dan strategi komputasi RLVR

Laptop: MSI GF65 Thin, i7 gen 10 seri H, GTX 1660 Ti 6 GB (Turing, tanpa tensor core, tanpa BF16), RAM 16 GB.

| Tingkat | Tempat | Model | Tujuan |
|---|---|---|---|
| 1 | Laptop (WSL2) | ~0,5B, 4-bit + LoRA, G = 4, konteks pendek | Debug pipeline: generator, reward, parser, logging, checkpoint |
| 2 | Colab/Kaggle T4 16 GB | ~1,5B, LoRA | Eksperimen sungguhan Tugas B dan tabel pembanding |
| 3 | GPU sewaan per jam (opsional) | ~3B | Hanya bila tingkat 2 menjanjikan |

Pengaturan Turing: FP16 aktif, BF16 nonaktif; pantau NaN (turunkan learning rate, perketat gradient clipping bila muncul); attention SDPA (tanpa FlashAttention 2). Dengan LoRA, model referensi = model dasar dengan adapter dimatikan. β = 0 (tanpa KL) diuji sebagai varian, bukan default. Checkpoint setiap 25–50 langkah, disimpan di luar sesi cloud. Library: TRL (GRPO), LoRA/PEFT, kuantisasi 4-bit; vLLM hanya di Linux dengan VRAM memadai (tingkat 2 ke atas).

### 10.3 R2 — Eksperimen arah harga (opsional)

- Target: arah atau return 1 hari dan 7 hari.
- Model: LightGBM dan Kronos, dibandingkan random walk / forecast naive.
- Walk-forward, uji Diebold-Mariano, evaluasi setelah biaya transaksi.
- Pre-registered di stream 2.
- Hasil yang paling mungkin adalah tidak mengalahkan naive; didokumentasikan apa adanya sebagai negative result.

---

## 11. Infrastruktur lokal, backup, dan secret

### 11.1 Compose

`infra/compose.yaml`:

```yaml
services:
  db:
    image: pgvector/pgvector:pg18     # Postgres 18 + pgvector; pin tag ini
    container_name: ledger-db
    restart: unless-stopped
    environment:
      POSTGRES_DB: ledger
      POSTGRES_USER: ledger
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    ports:
      - "127.0.0.1:5432:5432"
    volumes:
      - ledger-pgdata:/var/lib/postgresql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ledger -d ledger"]
      interval: 10s
      timeout: 5s
      retries: 5

  ml-worker:
    image: ghcr.io/<user>/zenith-ml:${ML_TAG}   # tag eksplisit dari .env, bukan latest
    container_name: ledger-ml
    restart: unless-stopped
    depends_on:
      db:
        condition: service_healthy
    environment:
      DATABASE_URL: postgresql://ledger:${POSTGRES_PASSWORD}@db:5432/ledger
    ports:
      - "127.0.0.1:8765:8765"         # endpoint embedding/rerank internal
    volumes:
      - ml-models:/models             # cache bobot model

  ml-trainer:                          # hanya dijalankan manual: docker compose --profile gpu run ml-trainer ...
    image: ghcr.io/<user>/zenith-ml:${ML_TAG}
    profiles: ["gpu"]
    environment:
      DATABASE_URL: postgresql://ledger:${POSTGRES_PASSWORD}@db:5432/ledger
    volumes:
      - ml-models:/models
      - ./runs:/runs
    deploy:
      resources:
        reservations:
          devices:
            - driver: nvidia
              count: 1
              capabilities: [gpu]

volumes:
  ledger-pgdata:
  ml-models:
```

- Image Postgres 18: volume di `/var/lib/postgresql` (bukan `/var/lib/postgresql/data`).
- Named volume, bukan bind mount ke folder Windows, untuk data Postgres.
- Port hanya di 127.0.0.1. Port 5432 bentrok → ganti sisi kiri ke 5433.
- Untuk mengembangkan `zeNitH-ML` secara lokal, buat `compose.override.yaml` (tidak di-commit) yang mengganti `image` dengan `build: ../../zeNitH-ML`.

### 11.2 Pengalaman "hampir tanpa command"

- Docker Desktop auto-start saat login; container `restart: unless-stopped`.
- Aplikasi mengecek koneksi DB dan endpoint ml-worker saat dibuka; gagal → pesan jelas, bukan crash.
- Migration skema otomatis saat startup (`sqlx migrate`).

### 11.3 Backup (3-2-1)

Risiko: `docker compose down -v`, hapus volume dari UI, reset Docker Desktop/WSL, disk rusak, laptop hilang.

1. Snapshot terjadwal (harian, setelah anchor, saat aplikasi ditutup):
   ```
   docker exec ledger-db pg_dump -U ledger -Fc -f /tmp/ledger.dump ledger
   docker cp ledger-db:/tmp/ledger.dump <folder-backup>/ledger-YYYY-MM-DD.dump
   ```
   Jangan `pg_dump ... > file` di Windows PowerShell versi lama. Rotasi 7 harian, 4 mingguan, 12 bulanan.
2. Enkripsi AES-256-GCM sebelum keluar laptop; kunci di Windows Credential Manager + recovery key terpisah.
3. Salin ke luar lokasi (cloud atau homelab; diputuskan di Fase 3).
4. Ekspor berkala ke CSV/JSON.
5. Restore & verify: pulihkan ke database sementara, `verify_history` semua stream, bandingkan dengan head on-chain.

Bobot model dan cache embedding tidak perlu di-backup (bisa diunduh/dibangun ulang); `model_runs` dan tabel lain ikut `pg_dump`.

### 11.4 Secret

- Windows Credential Manager (crate `keyring`): API key Bybit read-only, API key Anthropic, private key wallet anchoring testnet, kunci enkripsi backup, password database.
- `infra/.env` lokal dan di-gitignore; sediakan `infra/.env.example`.
- Tidak ada secret di frontend, log, atau repo.

### 11.5 Anggaran RAM (16 GB)

- Batasi WSL2 lewat `%UserProfile%\.wslconfig`, misalnya `memory=8GB` dan `swap=8GB`. Docker Desktop (Postgres + ml-worker) hidup di dalam batas ini.
- Sisa untuk Windows, aplikasi Tauri (WebView2), browser, dan editor.
- Saat RLVR atau fine-tuning lokal: tutup aplikasi berat lain, naikkan sementara ke `memory=10GB`, matikan `ml-worker` bila tidak perlu.

---

## 12. Stack

- **Rust**: `tauri` (v2), `tokio`, `serde`/`serde_json`, `rust_decimal`, `chrono` atau `time`, `uuid`, `sqlx`, `reqwest`, `alloy`, `keyring`, `aes-gcm`, `thiserror`/`anyhow`, `proptest`
- **Frontend**: React + TypeScript + Vite + TanStack Query; `viem` di `apps/verify-web`
- **Database**: PostgreSQL 18 + pgvector (Docker)
- **Smart contract**: Solidity + Foundry
- **Python**: pandas, numpy, pytest, statsmodels/`arch`, LightGBM, scikit-learn, `hmmlearn`, PyTorch, library foundation model (Kronos, Chronos, TimesFM, Moirai), FastAPI (internal ml-worker), TRL/PEFT (RLVR)
- **LLM**: Anthropic API (Sonnet 5.5 effort high, Haiku 5.5)
- **CI**: GitHub Actions per repo (`cargo fmt --check`, `cargo clippy`, `cargo test`, `forge test`, Slither, pytest, ruff, Gitleaks, Semgrep, Trivy); image ml-worker ke GHCR. Mirror ke Forgejo di homelab opsional.

---

## 13. Model ancaman (untuk README)

Dijamin:
- Record yang sudah di-anchor (ledger, forecast, eksperimen) tidak bisa diubah, dihapus, disisipi, atau diurutkan ulang tanpa terdeteksi.
- Siapa pun bisa memverifikasi satu record tanpa melihat record lain, termasuk lewat `eth_call` langsung ke kontrak.
- Forecast yang lolos aturan `block_time < valid_from` terbukti dibuat sebelum periode yang diramal.
- Protokol dan test set eksperimen yang di-pre-register terbukti tidak diganti setelah hasil terlihat.
- Backup yang dipulihkan bisa dibuktikan asli dan diketahui kelengkapannya.

Tidak dijamin:
- Kebenaran isi transaksi (dicek lewat rekonsiliasi).
- Record dalam jendela sebelum anchor (ledger: saksi independennya exchange).
- Bahwa saya tidak membuat banyak forecast lalu hanya menampilkan sebagian. Mitigasi: semua forecast dari satu `model_run` masuk stream yang sama dan berurutan; dashboard menampilkan seluruh stream, bukan pilihan.
- Pemulihan data dari chain (chain hanya menyimpan hash).
- Jaminan permanen di testnet (bisa di-reset); keandalan snapshot harga testnet.

---

## 14. Roadmap per fase

Setiap fase harus bisa dipakai dan di-demo sendiri.

**Fase 0 — Oracle Python**
- Buat repo `zeNitH-BE` (mulai dari `spec/`: dokumen ini, ADR awal dari bagian 2, spesifikasi hashing) dan `zeNitH-ML`. Pasang `CLAUDE.md`, `.claude/settings.json`, dan CI di keduanya sejak commit pertama.
- Pindahkan `crypto_analyzer` ke `zeNitH-ML`, pisahkan logika ledger dari notebook, perbaiki bug yang tercatat di `CLAUDE.md`.
- Test invariant: `Nilai = Cost basis + Unrealized PnL`, `Cost basis = Modal disetor + Realized PnL`, replay deterministik.
- Hashing v1 (stream 0) di Python. Generator fixture dan test vector; hasilnya di-PR ke `zeNitH-BE/spec/`; `spec/VERSION` = 1.
- Done: test Python hijau, fixture dan test vector tersedia.

**Fase 1 — Core Rust**
- Workspace Rust di `zeNitH-BE`; crate domain `ledger-core`, `ledger-hash` (termasuk proof + bitmask), `analytics`; kerangka `ledger-app` dengan port (trait) dan adapter palsu untuk test.
- Differential test terhadap semua fixture (ledger identik 8 desimal USD; statistik selisih relatif ≤ 1e-9). Hashing identik byte-per-byte dengan Python. Spesifikasi stream 0 dibekukan.
- Done: `cargo test` hijau termasuk property test.

**Fase 2 — Postgres + store**
- `adapter-postgres` di `zeNitH-BE`: migration bagian 4.2 dan 4.4, implementasi port `LedgerStore`, advisory lock, integration test dengan Postgres di container. Compose (`db` saja dulu) di `zeNitH-BE/infra/`.
- Migrasi data lama, koreksi #194, `verify_history(0)`. Backup manual `pg_dump`.
- Done: replay dari Postgres identik dengan sistem lama; UPDATE/DELETE ditolak; ubah satu byte → verifikasi gagal.

**Fase 3 — Aplikasi Tauri + dashboard + backup otomatis**
- Repo `zeNitH-FE` (aplikasi desktop). Command `invoke` (adapter penggerak tipis ke use case `ledger-app`): catat event, list, reversal, summary, alokasi + drift, laporan risiko. Dashboard React, cek kesehatan DB, mode demo.
- Backup terjadwal + enkripsi + luar lokasi + restore & verify (verifikasi chain aktif setelah Fase 6). Putuskan tujuan backup.
- Done: aplikasi dibuka dua klik dengan data asli; backup bisa dipulihkan.

**Fase 4 — Reconciler + LLM**
- `exchange_fills` (Bybit read-only), engine pencocokan, `proposals` + UI approval.
- Crate `ai`: router Haiku/Sonnet, cache berbasis maksud, prompt caching, `llm_calls`, tool 7.4 (kecuali yang bergantung Fase 5 dan 7).
- Done: selisih USDT (bagian 15) terjelaskan atau terbukti tidak bisa dijelaskan; hit rate cache terukur.

**Fase 5 — RAG**
- Tabel `documents`/`chunks`, endpoint embedding/rerank di `ml-worker`, ingest, contextual prefix, hybrid search + RRF + rerank, tool `search_knowledge` dengan filter waktu.
- Done: set evaluasi 30 pertanyaan, recall@5 dan MRR terukur, ablasi dan perbandingan long context terdokumentasi.

**Fase 6 — Anchoring (kontrak v2)**
- Repo `zeNitH-CHAIN`: kontrak + test Foundry (termasuk `verifyLeaf` terhadap test vector spec) + Slither, deploy testnet, `deployments/998.json`, verifikasi source, ABI di GitHub Release.
- Scheduler stream 0, `verify_record`, ekspor paket bukti, `zeNitH-FE/apps/verify-web`, snapshot harga dari konfigurasi.
- Done: anchor harian berjalan; demo ubah satu event di DB → pre-anchor check menolak; satu event terverifikasi lewat `eth_call` dan lewat browser.

**Fase 7 — ML**
- 7a: `prices_1h`, baseline volatilitas (EWMA, GARCH, HAR) + evaluasi QLIKE/MZ/DM, `model_runs`.
- 7b: VaR dengan ACI + uji Kupiec/Christoffersen; integrasi ke laporan risiko.
- 7c: regime (HMM), Ledoit-Wolf, anomali (Isolation Forest).
- 7d: foundation model (zero-shot, lalu fine-tune Kronos-small bila VRAM cukup); masuk produk hanya bila menang secara statistik.
- Stream 1: spesifikasi hashing forecast, anchoring segera, dashboard track record terverifikasi.
- Done: forecast harian otomatis, ter-anchor sebelum `valid_from`, dan dievaluasi terhadap realisasi.

**Fase 8 — Packaging dan CI**
- Installer Windows di GitHub Release, README showcase per repo (arsitektur, model ancaman, cara verifikasi, demo, hasil eksperimen), matriks kompatibilitas versi di `zeNitH-BE/spec/`, opsional GitHub organization yang menautkan keempat repo. Tag rilis dibuat oleh saya.

**Riset R1 — RLVR** (setelah Fase 4; bagian 10.1–10.2): pre-registration stream 2 → tingkat 1 di laptop → tingkat 2 di T4 → laporan (model card, kurva, pass@k).

**Riset R2 — Arah harga** (setelah Fase 7a; bagian 10.3).

**Opsional**: MCP server read-only, DuckDB untuk analitik riwayat harga, sinkronisasi multi-perangkat.

---

## 15. Urusan terbuka

Nominal untuk dua butir pertama ada di catatan pribadi `crypto_analyzer/KONTEKS_SESI_PORTOFOLIO.md` (di luar repo), tidak dikutip di sini.

- **#194 LOSS** tercatat kebanyakan. Jumlah benar = saldo USDT buku sebelum LOSS − saldo USDT asli di exchange.
- **Selisih USDT yang belum terjelaskan**, kandidat:
  - 13 Sep: BUY BTC tanpa SELL USDT, dan USDT BUY yang asalnya tidak jelas
  - 7 Sep: hasil jual PUMP tidak tercatat masuk USDT
  - fee trading yang tidak pernah dicatat
  - (3 Nov BTC + DEPOSIT sudah dikonfirmasi benar.)
- **Tujuan backup luar lokasi** (cloud atau homelab): diputuskan di Fase 3.
- **Model embedding RAG**: dipilih lewat evaluasi di Fase 5.
- **Daftar indeks perps untuk snapshot harga di testnet**: dicari saat Fase 6.

---

## 16. Alur kerja Git dan commit

### 16.1 Prinsip

- **Hanya saya yang membuat commit.** Claude Code tidak pernah menjalankan perintah yang membuat, mengubah, atau mengirim commit, dan tidak pernah men-stage file. Claude Code hanya menyiapkan commit plan (16.2) untuk saya jalankan sendiri.
- **Commit atomik**: satu commit = satu perubahan logis. Refactor terpisah dari perubahan perilaku; format/lint terpisah; bump dependensi terpisah; test ikut bersama kode yang dites; file hasil generate ikut bersama sumbernya.
- **Setiap commit bisa di-build dan lolos test** (riwayat bisa di-`git bisect`). Urutan commit dalam plan disusun untuk menjamin ini.
- **Conventional Commits, dalam bahasa Inggris**: `type(scope): subject`, subject imperatif, maksimal 72 karakter, tanpa titik di akhir. Body menjelaskan *kenapa*, bukan *apa*. Footer untuk rujukan (`Refs: PROJECT_PLAN §5.1`, `Refs: ADR-0007`) dan `BREAKING CHANGE:` bila ada.
- Type yang dipakai: `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `build`, `ci`, `chore`, `style`.
- Scope per repo:

| Repo | Scope |
|---|---|
| `zeNitH-FE` | `ui`, `commands`, `bundle`, `verify-web`, `vendor`, `deps` |
| `zeNitH-BE` | `core`, `hash`, `analytics`, `app`, `postgres`, `exchanges`, `hyperevm`, `anthropic`, `mlworker`, `secrets`, `mcp`, `infra`, `spec`, `adr`, `vendor`, `deps` |
| `zeNitH-CHAIN` | `anchor`, `verify`, `deploy`, `vendor`, `deps` |
| `zeNitH-ML` | `oracle`, `data`, `vol`, `var`, `regime`, `anomaly`, `cov`, `rag`, `worker`, `rlvr`, `exp`, `deps` |

### 16.2 Format commit plan

Dipicu saat saya meminta "commit message", "buatkan commit", atau sejenisnya. Claude Code:

1. Menjalankan perintah baca saja: `git status`, `git diff`, `git diff --staged`.
2. Mengelompokkan perubahan menjadi commit atomik dan mengurutkannya agar setiap commit lolos build dan test.
3. Untuk setiap commit, menulis blok berikut. Bila satu file berisi perubahan untuk lebih dari satu commit, sebutkan hunk mana yang dipilih saat `git add -p`.
4. Menandai file yang sebaiknya tidak di-commit (misalnya `.env`, file sementara, output build).
5. Tidak menjalankan perintah apa pun dari plan.

Contoh:

```
Commit 1/3
  Stage:
    git add crates/ledger-hash/src/merkle.rs
    git add -p crates/ledger-hash/src/lib.rs      # pilih hunk: `pub mod merkle;` dan re-export
  Cek sebelum commit:
    cargo test -p ledger-hash
  Message:
    feat(hash): add positional Merkle proof with direction bitmask

    Levels where a node is promoted produce no proof element, so the
    bitmask indexes proof elements rather than tree levels. Bit i = 1
    means sibling i is on the left.

    Refs: PROJECT_PLAN §5.1

Commit 2/3
  ...
```

Saya yang menjalankan `git add` dan `git commit` (lewat editor atau `git commit -m "<subject>" -m "<body>"`).

### 16.3 Penegakan lewat permission rules

Instruksi di `CLAUDE.md` hanya memengaruhi apa yang dicoba Claude; yang menegakkan adalah permission rules Claude Code. Pasang aturan ini di **dua tempat**: `~/.claude/settings.json` (berlaku untuk semua repo di laptop) dan `.claude/settings.json` di setiap repo (ikut tersimpan bersama repo). Aturan deny selalu menang atas allow di level mana pun.

```json
{
  "permissions": {
    "deny": [
      "Bash(git commit)",
      "Bash(git commit *)",
      "Bash(git * commit *)",
      "Bash(git commit-tree *)",
      "Bash(git add *)",
      "Bash(git * add *)",
      "Bash(git push)",
      "Bash(git push *)",
      "Bash(git * push *)",
      "Bash(git tag *)",
      "Bash(git merge *)",
      "Bash(git rebase *)",
      "Bash(git cherry-pick *)",
      "Bash(git revert *)",
      "Bash(git am *)",
      "Bash(git pull)",
      "Bash(git pull *)",
      "Bash(git reset *)",
      "Bash(git update-ref *)",
      "Bash(gh pr merge *)",
      "Bash(gh release *)"
    ],
    "ask": [
      "Bash(git checkout *)",
      "Bash(git switch *)",
      "Bash(git restore *)",
      "Bash(git stash *)",
      "Bash(git clean *)"
    ],
    "allow": [
      "Bash(git status)",
      "Bash(git status *)",
      "Bash(git diff)",
      "Bash(git diff *)",
      "Bash(git log *)",
      "Bash(git show *)"
    ],
    "disableBypassPermissionsMode": "disable"
  }
}
```

Catatan:
- Pola `git * commit *` dan `git * push *` menangkap bentuk seperti `git -C ../repo commit ...`. Efek sampingnya, perintah baca seperti `git log --grep commit` juga ikut tertolak; itu harga yang diterima.
- `git add` ikut dilarang karena men-stage berarti menentukan isi commit.
- `disableBypassPermissionsMode` mencegah sesi berjalan dalam mode yang melewati pemeriksaan izin.
- Verifikasi dengan `/permissions` di Claude Code setelah memasang, dan uji sekali dengan meminta Claude Code melakukan commit: permintaan itu harus ditolak oleh tool, bukan hanya oleh "niat baik" model.

### 16.4 Template `CLAUDE.md` per repo

```markdown
# <nama-repo>

Bagian dari Verifiable Crypto Portofolio Ledger.
Rencana lengkap: `../zeNitH-BE/spec/PROJECT_PLAN.md`.
Sebelum bekerja, baca bagian yang relevan: §0, §3.2, <bagian khusus repo ini>.

## Aturan git (wajib, tanpa pengecualian)
- Jangan pernah menjalankan git commit, git add, git push, git tag, git merge,
  git rebase, git cherry-pick, git revert, git reset, git pull, atau gh pr merge.
  Semua commit dibuat oleh saya.
- Yang boleh: git status, git diff, git log, git show.
- Saat saya meminta commit message: buat commit plan terpartisi sesuai
  PROJECT_PLAN.md §16.2, lalu berhenti. Jangan menjalankan perintah dari plan.

## Repo ini
- Peran: <satu kalimat>
- Bergantung pada (versi dipin): <daftar>
- Build / test / lint: <perintah>
- Scope commit yang valid: <dari §16.1>
```

### 16.5 Branch, PR, dan tag

- Trunk-based: `main` dilindungi (wajib CI hijau), branch fitur berumur pendek, PR tetap dipakai walau bekerja sendiri supaya CI berjalan.
- Merge dengan **rebase merge atau merge commit, bukan squash**, supaya partisi commit tetap utuh di `main`.
- Tag SemVer per repo (`v0.4.0`), semuanya dibuat oleh saya. Versi spec dicatat di `zeNitH-BE/spec/VERSION` dan disebut di catatan rilis be.
- Changelog bisa di-generate dari Conventional Commits (misalnya git-cliff), dijalankan oleh saya.

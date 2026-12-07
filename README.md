<!-- # zeNitH-BE

Backend Rust untuk **zeNitH**, ledger portofolio crypto yang riwayatnya bisa dibuktikan tidak pernah diubah.

## Gambaran app akhir

zeNitH adalah aplikasi desktop (Tauri + React) yang dipakai sehari-hari untuk mencatat dan menganalisis portofolio crypto dengan metode average cost, dengan USDT sebagai kas.

```
Aplikasi desktop (Tauri, jalan lokal)
├── Frontend React: dashboard, riwayat event, risiko, asisten, persetujuan koreksi, verifikasi
└── Backend Rust (crate dari repo ini)
    ├── domain    ledger-core, ledger-hash, analytics      (murni, tanpa I/O)
    ├── aplikasi  ledger-app: use case + port (trait)
    └── adapter   Postgres, exchange, HyperEVM, LLM, ml-worker, secret store

Docker lokal
├── db         PostgreSQL + pgvector
└── ml-worker  Python: forecast volatilitas, VaR, regime, anomali, embedding

Di luar laptop
├── Kontrak LedgerAnchor di HyperEVM testnet
├── Halaman verifikasi statis
└── Backup terenkripsi
```

Alur hariannya:

1. Setiap transaksi dicatat sebagai **event append-only**. Tidak ada UPDATE atau DELETE; koreksi dilakukan dengan event `REVERSAL` lalu event yang benar.
2. Saldo, posisi, dan PnL selalu dihitung ulang dari nol: `replay(events) -> state`, fungsi murni yang deterministik.
3. Setiap event diberi hash yang mengunci seluruh riwayat sebelumnya (hash chain). Secara berkala satu batch event diringkas menjadi root Merkle dan di-anchor ke kontrak di HyperEVM.
4. Siapa pun yang memegang satu record beserta bukti Merkle-nya bisa memverifikasi record itu terhadap chain, tanpa melihat record lain.
5. Buku dicocokkan dengan data exchange (rekonsiliasi). Asisten LLM menjelaskan selisih dan mengusulkan koreksi, tetapi tidak pernah menghitung angka atau menulis langsung ke ledger.
6. Model ML memprediksi risiko (volatilitas, VaR terkalibrasi, regime, anomali), bukan arah harga. Forecast di-anchor sebelum periodenya dimulai, sehingga track record forecast bisa dibuktikan tidak disusun ulang.

## Repo

| Repo | Isi |
|---|---|
| `zeNitH-BE` (ini) | Workspace Rust: domain, use case, adapter; kontrak data di `spec/` |
| `zeNitH-ML` | Oracle Python (implementasi acuan), ml-worker, riset |
| `zeNitH-FE` | Aplikasi desktop Tauri + React, halaman verifikasi |
| `zeNitH-CHAIN` | Kontrak Solidity LedgerAnchor (Foundry) |

## Aturan pembukuan

Average cost, USDT = kas. Posisi menyimpan `(quantity, cost)`, bukan harga rata-rata. Nilai USD dibulatkan half-even ke 8 desimal, sekali per nilai, dari hasil hitung eksak.

| Event | Kas | Modal | Posisi | Realized PnL |
|---|---|---|---|---|
| DEPOSIT | + amount | + amount | | |
| WITHDRAW | − amount | − amount | | |
| BUY | − (amount + fee) | | + qty, + amount | − fee |
| SELL | + (amount − fee) | | − qty, − cost dilepas | + amount − cost dilepas − fee |
| LOSS | − amount | | | − amount |
| PROFIT | + amount | | | + amount |
| FIAT_BUY | | + (amount + fee) | + qty, + amount | − fee |
| FIAT_SELL | | − (amount − fee) | − qty, − cost dilepas | + amount − cost dilepas − fee |
| AIRDROP | | | + qty, + amount | + amount |
| COIN_LOSS | | | − qty, − cost dilepas | − cost dilepas |
| SWAP | | | − qty `asset`, − cost dilepas; + `to_quantity` `to_asset`, + (amount − fee) | + amount − cost dilepas − fee |
| REVERSAL | event sasarannya dianggap tidak pernah terjadi | | | |

`amount = quantity × price_usd` untuk semua event yang menyentuh posisi, kecuali SWAP. SWAP menukar koin ke koin pada nilai pasar `amount` (tanpa `price_usd`), dengan `0 ≤ fee < amount`; `asset` dan `to_asset` harus berbeda dan bukan USDT (USDT ↔ koin tetap BUY/SELL). Cost dilepas = `cost × qty_keluar / qty_pegang`; melepas semuanya mengambil seluruh cost. Invariant yang selalu berlaku secara eksak:

```
kas + jumlah cost posisi = modal disetor + realized PnL
```

## Hashing v1 (stream 0, ledger)

```
leaf_hash_n  = keccak256(0x00 || salt_n || canonical_payload_n)
chain_hash_0 = 32 byte nol
chain_hash_n = keccak256(chain_hash_{n-1} || leaf_hash_n)
node         = keccak256(0x01 || left || right)
```

- `canonical_payload`: JSON UTF-8, key terurut, tanpa spasi, non-ASCII tidak di-escape, field kosong ditulis `null`. Field: `v`, `seq`, `event_id`, `type`, `occurred_at`, `recorded_at`, `asset`, `quantity` (18 desimal), `price_usd`, `amount_usd`, `fee_usd` (8 desimal), `source`, `note`, `reverses_seq`.
- Timestamp UTC dengan format tetap `YYYY-MM-DDTHH:MM:SS.ffffffZ`. Decimal ditulis sebagai string berskala tetap, tanpa `-0`.
- Salt 32 byte acak per record, sehingga isi record tidak bisa ditebak dari hash-nya.
- Merkle posisional; node ganjil dinaikkan apa adanya (tidak diduplikasi); batch satu record: root = leaf.
- Bukti Merkle = daftar hash saudara + bitmask arah (bit i = 1 bila saudara ke-i ada di kiri). Level tanpa saudara tidak menghasilkan elemen bukti.
- `head_hash` sebuah batch = `chain_hash` pada `seq` terakhir batch itu.

Test vector di `spec/test-vectors/stream0-v1.json` wajib dihasilkan byte-per-byte sama oleh setiap implementasi (Rust, Python, TypeScript, Solidity).

## Hashing v2

Event baru dicatat dengan `hash_version = 2`; event lama tetap `hash_version = 1` dan tidak pernah di-hash ulang. Setiap baris diverifikasi dengan versinya sendiri, dan rantai v1 → v2 bersambung tanpa reset.

- Payload v2 sama dengan v1 ditambah `to_asset` dan `to_quantity` (18 desimal), jadi 16 key terurut, dengan `"v": 2`. Event selain SWAP menulis keduanya `null`.
- v1 menolak SWAP dan event yang punya `to_asset`/`to_quantity`; versi selain 1 dan 2 ditolak.
- Test vector `spec/test-vectors/stream0-v2.json` memuat rantai v2 murni dan rantai campuran v1 → v2.

## Verifikasi

Sebuah paket bukti berisi payload kanonik, salt, daftar saudara, bitmask, stream, dan batch_id. Tiga jalur verifikasi, dari yang paling tidak bergantung pada pemilik ledger:

1. Hitung leaf dari payload dan salt, lalu `eth_call` ke `verifyLeaf` di kontrak.
2. Halaman verifikasi statis yang menghitung leaf dan root di browser lalu membaca anchor dari kontrak.
3. Aplikasi desktop.

Yang dijamin: record yang sudah di-anchor tidak bisa diubah, dihapus, disisipi, atau diurutkan ulang tanpa terdeteksi; satu record bisa diverifikasi tanpa membuka record lain; forecast yang di-anchor sebelum periodenya terbukti dibuat lebih dulu.

Yang tidak dijamin: kebenaran isi transaksi (itu tugas rekonsiliasi), record yang belum masuk anchor, pemulihan data dari chain (chain hanya menyimpan hash), dan keabadian testnet.

## Isi repo

```
crates/
  ledger-core/       replay, validasi, aturan average cost
  ledger-hash/       payload kanonik, keccak256, Merkle, bukti
  ledger-app/        use case + port (LedgerStore, PriceStore, PriceSource, SettingsStore, CategoryStore, CategorySource, Clock, SaltSource)
  adapter-postgres/  implementasi LedgerStore, PriceStore, SettingsStore, CategoryStore, migration
  adapter-prices/    harga per jam: Binance klines, fallback CoinGecko; kategori aset dari CoinGecko
  backup/            backup terenkripsi (Argon2id + AES-256-GCM), file dan rotasi
bins/
  ledger-restore/    pulihkan backup ke database baru lalu verifikasi chain
  ledger-price-purge/ hapus harga per jam yang salah untuk satu aset dan rentang
infra/               compose, roles.sql (sekali), grants.sql (ulang setelah tiap migration)
spec/
  fixtures/          kasus replay (ledger-v1, ledger-v2, ledger-v3) dari oracle Python
  test-vectors/      test vector hashing
  VERSION            versi kontrak data
```

## Menjalankan

```
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

Test Postgres berjalan bila `DATABASE_URL` diisi, misalnya dengan database dari `infra/`:

```
cp infra/.env.example infra/.env
docker compose -f infra/compose.yaml --env-file infra/.env up -d
DATABASE_URL=postgres://<user>:<password>@localhost:5432/<db> cargo test --workspace
```

## Backup dan restore

Backup berisi semua event persis seperti tersimpan (seq, field, salt, hash) dan baris `settings`. Harga dan kategori aset tidak ikut karena bisa diambil ulang.

- File `zenith-backup-YYYYMMDDTHHMMSSZ.zbk` (UTC) ditulis ke folder pilihan pengguna, misalnya folder yang disinkron ke cloud. Backup otomatis dibuat saat aplikasi dibuka bila backup terbaru berumur lebih dari 24 jam; 30 file terbaru disimpan, file lain yang bukan milik zeNitH tidak disentuh.
- Isi file dienkripsi AES-256-GCM dengan kunci dari passphrase (minimal 12 karakter) lewat Argon2id. Header (magic, versi, parameter Argon2, salt, nonce) ikut diautentikasi. Passphrase hilang berarti backup tidak bisa dibuka.
- Passphrase dinormalisasi ke Unicode NFC sebelum dicek panjangnya dan dipakai Argon2id, jadi bentuk NFC dan NFD dari passphrase yang sama membuka backup yang sama.
- Backup hanya dibuat dari chain yang lolos verifikasi, dan saat dibuka chain diverifikasi ulang.

Restore memakai kredensial pemilik database, tidak pernah menulis ke database aktif:

```
DATABASE_URL=postgres://<owner>:<password>@localhost:5432/postgres \
  cargo run -p ledger-restore -- <file.zbk> [--target-db ledger_restore_<akhiran>]
```

`ledger-restore` meminta passphrase tanpa echo (atau membacanya dari stdin bila bukan terminal), mendekripsi dan memverifikasi file, membuat database baru `ledger_restore_<akhiran>` (default: waktu UTC), menjalankan migration, menyalin event dan pengaturan, lalu memverifikasi ulang chain, jumlah event, dan head. Bila ada langkah yang gagal setelah database dibuat, database itu dihapus lagi. Setelah berhasil: arahkan aplikasi ke database baru (atau ganti namanya secara manual) dan jalankan ulang `infra/grants.sql` terhadapnya.

Harga per jam yang salah dihapus per hari penuh (UTC, `--from` dan `--to` tepat 00:00) dengan kredensial pemilik; tanpa `--yes` hanya menghitung baris. Refresh berikutnya mengisi ulang hari yang dihapus hanya bila masih dalam 365 hari terakhir dan sesudah hari pertama yang masih tersimpan, maksimal 20 rentang per refresh, atau lewat refresh ekor bila penghapusan mencapai data terbaru:

```
DATABASE_URL=postgres://<owner>:<password>@localhost:5432/<db>   cargo run -p ledger-price-purge -- --asset BTC --from 2026-01-01T00:00:00Z --to 2026-01-02T00:00:00Z [--yes]
```

## Lisensi

MIT -->

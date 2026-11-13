# zeNitH-BE

Bagian dari Verifiable Crypto Portofolio Ledger.
Nama repo di GitHub: `zeNitH-BE` dan `zeNitH-ML`. Folder lokalnya masih
`portofolio-be` dan `portofolio-ml`.
Rencana lengkap: `spec/PROJECT_PLAN.md` (repo ini adalah rumahnya).
Sebelum bekerja, baca bagian yang relevan: §0, §3.2, §4, §5, §14.

## Aturan git (wajib, tanpa pengecualian)
- Jangan pernah menjalankan git commit, git add, git push, git tag, git merge,
  git rebase, git cherry-pick, git revert, git reset, git pull, atau gh pr merge.
  Semua commit dibuat oleh saya.
- Yang boleh: git status, git diff, git log, git show.
- Saat saya meminta commit message: buat commit plan terpartisi sesuai
  PROJECT_PLAN.md §16.2, lalu berhenti. Jangan menjalankan perintah dari plan.

## Privasi (wajib, tanpa pengecualian)
- Informasi pribadi saya tidak boleh masuk ke repo ini dalam bentuk apa pun:
  total aset/kekayaan, saldo, modal disetor, nominal transaksi asli, dan
  agregat yang diturunkan darinya. Berlaku untuk kode, komentar, test, fixture,
  spec, ADR, dan commit message.
- Angka asli tinggal di `../crypto_analyzer/KONTEKS_SESI_PORTOFOLIO.md`, di luar
  semua repo. Spec merujuk ke sana, tidak mengutip angkanya.
- Saat menyusun commit plan, tandai file atau baris yang memuat data pribadi.

## Repo ini
- Peran: workspace Rust (domain, aplikasi, adapter) dan `spec/`, satu-satunya
  sumber kontrak antar-repo. Saat ini baru berisi `spec/`.
- Bergantung pada (versi dipin): belum ada.
- Build / test / lint: belum ada (workspace Rust dibuat di Fase 1).
- Scope commit yang valid: `core`, `hash`, `analytics`, `app`, `postgres`,
  `exchanges`, `hyperevm`, `anthropic`, `mlworker`, `secrets`, `mcp`, `infra`,
  `spec`, `adr`, `vendor`, `deps`

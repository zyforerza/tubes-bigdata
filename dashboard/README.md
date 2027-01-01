# Dashboard Looker Studio

- **Tautan dashboard:** _(isi setelah dashboard dibuat dan dibagikan "siapa saja yang memiliki link dapat melihat")_
- **Sumber data:** warehouse ELT di Neon (schema `mart`), lewat konektor PostgreSQL bawaan Looker Studio (koneksi live, bukan impor CSV).
- **Alasan memakai mart ELT:** mart sudah menyediakan tabel agregat (`agg_bulanan`, `agg_jalan`, `agg_hari_jam`) dan view datar `v_dashboard`, sehingga Looker Studio cukup menjalankan query ringan; tabel log `meta.*` juga ada di database yang sama untuk halaman kualitas data.
- **Panduan langkah demi langkah:** `../docs/panduan_dashboard_looker_studio.md`.
- **Tangkapan layar:** simpan di folder ini (`halaman_1.png`, `halaman_2.png`, `halaman_3.png`, `koneksi.png`) untuk laporan.

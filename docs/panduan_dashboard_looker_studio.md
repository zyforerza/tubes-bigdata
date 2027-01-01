# Panduan Membangun Dashboard di Looker Studio

Dashboard memakai **mart ELT** di Neon. Panduan ini memenuhi lima kriteria wajib rules Bagian 8: koneksi langsung, 3–6 KPI dengan pembanding, tren waktu yang granularitasnya bisa diubah, distribusi + perbandingan, dan minimal tiga filter.

## 1. Hubungkan Looker Studio ke Neon

Ikuti panduan resmi Neon (https://neon.com/docs/connect/connect-looker-studio):

1. Di Neon Console, buka proyek ELT → **Connect** → **Show password**, salin string koneksinya. Contoh: `postgresql://neondb_owner:PASSWORD@ep-xxxx-pooler.REGION.aws.neon.tech/neondb?sslmode=require`.
2. Di Looker Studio: **Create → Data source → PostgreSQL**, lalu isi:
   - **Host name or IP:** bagian setelah `@` sampai sebelum `/` (misalnya `ep-xxxx-pooler.REGION.aws.neon.tech`)
   - **Port:** kosongkan (5432)
   - **Database:** `neondb`
   - **Username** dan **Password:** dari string koneksi
3. Centang **Enable SSL**. Biarkan *Enable client authentication* tidak dicentang.
4. Unduh sertifikat `isrgrootx1.pem` dari https://letsencrypt.org/certs/isrgrootx1.pem lalu unggah di kotak **Server Certificate**.
5. Klik **Authenticate**. **Ambil tangkapan layar halaman ini** sebagai bukti koneksi untuk laporan.

Looker Studio hanya menampilkan tabel di schema `public`. Tabel kita ada di schema `mart` dan `meta`, jadi pilih **CUSTOM QUERY** dan buat lima sumber data berikut (satu sumber data per query):

| Nama sumber data | Custom query |
|---|---|
| `kecelakaan` | `SELECT * FROM mart.v_dashboard` |
| `bulanan` | `SELECT * FROM mart.agg_bulanan` |
| `jalan` | `SELECT * FROM mart.agg_jalan` |
| `validasi` | `SELECT * FROM meta.validasi WHERE run_id = (SELECT MAX(run_id) FROM meta.validasi)` |
| `eksperimen` | `SELECT * FROM meta.eksperimen_hasil` |

Neon tidur setelah 5 menit tanpa aktivitas, jadi saat dashboard pertama kali dibuka, data butuh beberapa detik untuk muncul.

## 2. Kolom hitung (calculated field) di sumber data `kecelakaan`

Buka sumber data `kecelakaan` → **Add a field**:

| Nama field | Rumus |
|---|---|
| Persen kecelakaan berat | `SUM(berat) / SUM(keparahan_diketahui)` (format: Percent) |
| Persen laporan sesuai | `SUM(laporan_sesuai) / SUM(laporan_dinilai)` (format: Percent) |
| Lokasi | ubah tipe kolom `lokasi` menjadi **Geo → Latitude, Longitude** |

Ubah juga tipe `tanggal` menjadi **Date & Time → Date**.

## 3. Halaman 1: Ringkasan Eksekutif

| Elemen | Pengaturan | Judul yang disarankan (berupa temuan) |
|---|---|---|
| Kontrol rentang tanggal | *Add a control → Date range control*, dimensi `tanggal`, default 2018-01-01 s.d. 2023-12-31 | |
| Kontrol `kategori_cuaca_api` | *Drop-down list* | |
| Kontrol `periode_waktu` | *Drop-down list* | |
| Kontrol `tingkat_keparahan` | *Drop-down list* | |
| Kartu KPI 1 | *Scorecard*, metrik `jumlah` (SUM), **Comparison date range: Previous period** | Jumlah kecelakaan |
| Kartu KPI 2 | Scorecard `berat` (SUM), pembanding periode sebelumnya | Kecelakaan berat |
| Kartu KPI 3 | Scorecard `Persen kecelakaan berat`, pembanding periode sebelumnya | Persentase kecelakaan berat |
| Kartu KPI 4 | Scorecard `cedera_fatal` (SUM), pembanding periode sebelumnya | Korban meninggal |
| Kartu KPI 5 | Scorecard `Persen laporan sesuai` | Kesesuaian laporan cuaca polisi |
| Tren | *Time series*, dimensi `tanggal`, metrik `jumlah` dan `berat`; aktifkan **Drill down** (Year → Year Month → Year Week → Date) agar granularitas harian/mingguan/bulanan bisa diubah | contoh: "Kecelakaan turun tajam pada April 2020, lalu naik kembali" |

Semua kontrol otomatis memengaruhi semua grafik yang memakai sumber data `kecelakaan` di halaman itu. Untuk berlaku di semua halaman: klik kanan kontrol → **Make report-level**.

## 4. Halaman 2: Analisis Detail

| Elemen | Pengaturan | Judul yang disarankan |
|---|---|---|
| Distribusi (histogram) | *Column chart*, dimensi `suhu_bin_5c` (urut naik), metrik `jumlah` | "Kecelakaan terbanyak terjadi pada suhu 20–25 °C" (sesuaikan dengan hasil) |
| Perbandingan | *Bar chart*, dimensi `kategori_cuaca_api`, metrik `Persen kecelakaan berat` | "Cuaca cerah justru memiliki persentase kecelakaan berat tertinggi" |
| Perbandingan 2 | *Bar chart*, dimensi `pencahayaan`, metrik `Persen kecelakaan berat` | "Kecelakaan dalam gelap lebih sering berakibat berat" |
| Top-N jalan | *Table* dari sumber data `jalan`, urut `peringkat_berat`, 10 baris | "Pulaski Rd mencatat kecelakaan berat terbanyak" |
| Pola hari × jam | *Pivot table with heatmap*, baris `nama_hari`, kolom `jam`, metrik `berat` | "Jumat pukul 14.00–18.00 paling rawan" |
| Peta | *Google Maps → Bubble map*, lokasi `Lokasi`, ukuran `berat` | "Kecelakaan berat terkonsentrasi di koridor arteri barat" |

## 5. Halaman 3: Kualitas Data dan Pipeline (nilai tambah)

| Elemen | Sumber data | Pengaturan |
|---|---|---|
| Hasil validasi | `validasi` | Table: `aturan`, `pemeriksaan`, `pelanggaran`, `status` |
| Waktu ETL vs ELT | `eksperimen` | Bar chart: dimensi `pipeline`, metrik `durasi_total_detik` (AVG), filter `fraksi = 1` |
| Skalabilitas | `eksperimen` | Line chart: dimensi `baris_fact`, metrik `durasi_total_detik` (AVG), breakdown `pipeline` |

## 6. Ketentuan tambahan

- Judul setiap grafik menyatakan temuan, bukan sekadar nama metrik. Sesuaikan contoh judul di atas dengan angka yang muncul di dashboard.
- Pakai warna konsisten: biru untuk ETL atau kecelakaan umum, ungu untuk ELT, merah hanya untuk kecelakaan berat.
- Tulis satuan dan periode data di subjudul (misalnya "2018–2023, Kota Chicago").
- Bagikan dashboard (*Share → Anyone with the link can view*), lalu tempel tautannya di `dashboard/README.md` dan laporan.
- Untuk laporan: tangkapan layar setiap halaman, tangkapan layar pengaturan koneksi, dan minimal tiga insight yang masing-masing menjawab pertanyaan analitik.

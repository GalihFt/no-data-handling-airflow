# PoC: No Data Handling pada Apache Airflow

## 1. Project Overview

PoC lokal untuk membuktikan bahwa tidak adanya batch merupakan kondisi normal.
Enam entity memiliki branching independen: batch tersedia diproses; batch kosong
dilewati; kerusakan data atau kegagalan operasional tetap menggagalkan DAG.
Implementasi lengkap berada langsung di root repository ini.

## 2. Background

Pipeline batch tidak selalu menerima data pada setiap waktu eksekusi. Menyamakan
batch kosong dengan error menimbulkan alarm palsu dan menyulitkan investigasi.

## 3. Current State

```mermaid
flowchart LR
  A[Start] --> B[Transform tanpa pengecekan]
  B --> C{Data tersedia?}
  C -->|Ya| D[Simpan dan cleanup]
  C -->|Tidak| E[FAILED: false failure]
```

## 4. Problem Statement

Kita perlu membedakan **NO_DATA** dari permission denied, file corrupt, schema
salah, transformasi gagal, dan output gagal disimpan. Mengabaikan semua exception
akan menutupi error yang sebenarnya.

## 5. Proposed Solution

```mermaid
flowchart TD
  A[Start] --> B[Check data per entity]
  B -->|AVAILABLE| C[Transform]
  B -->|NO_DATA| D[Log no_data: SUCCESS]
  B -->|Actual error| X[FAILED]
  C --> E[Atomic save + validasi L1]
  E --> F[Validasi fingerprint + cleanup]
  F --> G[Finish: none_failed_min_one_success]
  D --> G
  G --> H[End: all_success untuk enam finish]
```

## 6. Project Objective

Buktikan bahwa semua staging kosong tetap menghasilkan DAG SUCCESS, masing-masing
entity independen, dan actual failure menghasilkan DAG FAILED tanpa menghapus input.

## 7. Scope

Python, Pandas, CSV lokal, Airflow **3.4.0**, Python container 3.12,
PostgreSQL 16 untuk metadata, LocalExecutor, Docker Compose V2. Tidak ada layanan
cloud, API eksternal, database business data, atau ETL framework. PostgreSQL tidak
dipublikasikan ke host. UI hanya bind ke loopback host.

## 8. Technical Architecture

Service `postgres` menyimpan metadata dalam named volume khusus project.
`airflow-init` melakukan migrasi dan menyiapkan akun demo. `airflow-api-server`
melayani UI dan execution API, `airflow-scheduler` menjalankan LocalExecutor,
dan `airflow-dag-processor` membaca definisi DAG. Tidak diperlukan Celery worker,
Redis, maupun triggerer karena tidak ada deferrable task.

Bind mount `staging`, `l1`, `working`, dan `logs` dapat diakses host dan container,
serta bertahan setelah restart atau `docker compose down`. Folder `dags`,
`scripts`, dan `tests` di-mount read-only. `PYTHONPATH=/opt/airflow` memungkinkan
import `scripts`. `working/<hash-run-id>/<source>/<entity>/` menampung file unik;
dataset tidak masuk XCom. Dependency dipasang saat image build, bukan saat DAG run.

Referensi versi dan konfigurasi: [Airflow releases](https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html),
[configuration](https://airflow.apache.org/docs/apache-airflow/3.4.0/configurations-ref.html),
[execution API](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/web-stack.html).
Operator menggunakan `airflow.providers.standard`, DAG/TaskGroup menggunakan
`airflow.sdk`. Base image sudah memasang Airflow beserta provider standar;
Dockerfile mempertahankan versi Airflow saat memasang dependency project.

## 9. Project Structure

```text
poc-no-data-handling/
├── dags/no_data_handling.py
├── scripts/
│   ├── __init__.py
│   ├── generate_dummy_data.py
│   ├── transformation.py
│   └── demo_cleanup_change.py
├── staging/
│   ├── motorkux/{customer,sales,vehicle}.csv
│   └── astranet/{dealer,inventory,transaction}.csv
├── l1/{motorkux,astranet}/.gitkeep
├── working/.gitkeep
├── logs/.gitkeep
├── tests/
│   ├── test_no_data_handling.py
│   ├── test_dag_integration.py
│   ├── compose.readonly.yaml
│   └── compose.permission.yaml
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
├── pytest.ini
├── .env.example
├── .gitignore
├── .dockerignore
└── README.md
```

## 10. DAG Flow

DAG ID `poc_no_data_handling`; manual schedule, catchup false, max active runs 1,
timezone Asia/Jakarta, fixed start 2025-01-01, retries 0. Tags:
`poc`, `branching`, `no-data-handling`.

`start` → dua source TaskGroup → tiga entity TaskGroup per source → `end`.
Total 44 task: dua global dan tujuh per entity. Entity dapat berjalan paralel
dengan batas parallelism 6. Tidak ada file staging yang dibaca saat DAG parsing.

## 11. Branching Mechanism

`check_data` mengecek direktori dengan enumerasi, membaca bytes dan CSV dengan
Pandas, memvalidasi kolom, lalu menentukan jumlah baris. Missing file pada
direktori valid, file zero byte, dan header valid tanpa baris menghasilkan NO_DATA.
File whitespace saja tidak dianggap header yang valid. Parser strict memeriksa
kutip dan jumlah field agar CSV rusak tidak diam-diam diterima Pandas.

Return branch selalu fully qualified, misalnya `motorkux.sales.transform` atau
`motorkux.sales.no_data`. Metadata availability disimpan dengan XCom key
`availability`. Task lain hanya mengirim path, count, schema, dan fingerprint;
tidak ada DataFrame atau isi CSV di XCom.

## 12. Trigger Rule Explanation

`finish` memakai `none_failed_min_one_success`: menerima satu cabang SUCCESS dan
satu cabang SKIPPED; menolak FAILED maupun UPSTREAM_FAILED. Kegagalan check juga
menjalar ke finish. `end` mempunyai enam finish sebagai upstream dan memakai
`all_success`. Dengan demikian leaf task tidak menyamarkan actual failure.

| Status | Makna |
|---|---|
| SUCCESS | Task selesai normal, termasuk no_data |
| SKIPPED | Cabang tidak dipilih atau mengikuti upstream skipped |
| FAILED | Task sendiri mengalami error |
| UPSTREAM_FAILED | Task tidak dijalankan karena upstream gagal |

## 13. Dataset Description

Semua record fiktif, seed default 42, tanggal tetap, email `example.invalid`, nomor
telepon berupa penanda DUMMY. Tidak memakai identitas orang atau perusahaan nyata.

| Source | Entity | Baris | Kolom |
|---|---|---:|---|
| motorkux | customer | 100 | customer_id, customer_name, email, phone_number, city, registration_date |
| motorkux | sales | 500 | sales_id, customer_id, vehicle_id, dealer_id, sales_date, quantity, unit_price |
| motorkux | vehicle | 30 | vehicle_id, vehicle_name, vehicle_type, brand, production_year, price |
| astranet | dealer | 20 | dealer_id, dealer_name, city, province, status |
| astranet | inventory | 300 | inventory_id, dealer_id, vehicle_id, snapshot_date, stock_qty, minimum_stock |
| astranet | transaction | 500 | transaction_id, dealer_id, customer_id, transaction_date, transaction_type, amount |

Foreign ID memakai domain customer/vehicle/dealer yang sama. Transformasi trim
string, normalisasi kolom snake_case, deduplikasi, menambah `processed_at` UTC dan
`source_system`. Customer name uppercase/email lowercase; vehicle name/brand dan
dealer name uppercase; dealer status ACTIVE/INACTIVE; sales `total_amount`;
inventory `stock_status`; transaction type uppercase dan amount numerik.

## 14. Setup and Installation

Gunakan Docker Desktop Linux containers dengan Compose V2; sediakan sekitar 4 CPU
dan 6–8 GB RAM. Aktifkan Docker Desktop dan izinkan sharing direktori project
jika diminta. Jalankan PowerShell di direktori repository ini:

```powershell
Copy-Item .env.example .env
docker version
docker compose config --quiet
docker compose build
docker compose up -d
docker compose ps
```

Jangan menimpa `.env` yang sudah disesuaikan. Akun demo menggunakan SimpleAuthManager
untuk development; password berasal dari `.env`. Init menuliskan password pada
named volume auth, bukan DAG/XCom. Ganti secret/password sebelum lingkungan dibagikan.
Semua resource Compose memakai project `poc-no-data-handling`; jangan jalankan
`docker system prune` atau command penghapusan global.

Siapkan Python lokal untuk generator dummy data dan unit test. Jalankan dari root
project; Airflow tetap dijalankan di Linux container:

```powershell
python -m pip install -r requirements.txt
```

Opsional, gunakan virtual environment terpisah:

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python -m pytest -q -m "not integration"
```

## 15. Generate Dummy Data

Dataset awal sudah tersedia. Persiapan data dilakukan menggunakan **Python di
Windows**, dari root project, tanpa perlu menjalankan generator di container.
Pastikan dependency lokal sudah dipasang seperti bagian 14. Generator tidak pernah
dijalankan otomatis oleh DAG. Siapkan batch saat tidak ada DAG run aktif:

```powershell
python scripts/generate_dummy_data.py --scenario all_data --reset
```

Jika menggunakan virtual environment opsional, ganti `python` pada command
generator dengan `.\.venv\Scripts\python`.

Command ini **hanya membuat CSV di folder staging, belum menjalankan DAG**.
Folder tersebut di-mount ke container sehingga Airflow dapat membaca file yang
sama. Setelah generator selesai, trigger `poc_no_data_handling` melalui UI pada
http://localhost:18088 (lihat bagian 17). Persiapan data di host tidak mengubah
kebutuhan izin container untuk membaca staging dan menghapus input saat cleanup.

Tanpa `--reset`, keberadaan salah satu dari enam staging CSV membatalkan seluruh
operasi sebelum perubahan apa pun. `--reset` hanya menghapus enam nama file dummy
yang dikenal di staging project, tidak menggunakan wildcard dan tidak menyentuh
L1, log, maupun file lain. Path/symlink divalidasi terlebih dahulu. Gunakan seed
lain dengan `--seed 123`. Setelah cleanup, generator dapat dipanggil tanpa reset.

### Troubleshooting: PermissionError / Access is denied pada Windows

Jika `--reset` gagal pada `path.unlink()` dengan `PermissionError`, Python sudah
mencoba menghapus file lama, tetapi izin filesystem menolaknya. Menjalankan
generator di host saja tidak otomatis mengatasi masalah ini. Akun Windows harus
memiliki izin **Modify**, termasuk penghapusan file, pada staging. Container juga
memerlukan akses untuk membaca staging, menulis L1/working, dan melakukan cleanup.

Pada workspace ini, izin staging telah diperbaiki dan generator lokal dengan
`--scenario all_data --reset` sudah berhasil dijalankan kembali. Tidak perlu
mengulang perubahan izin jika generator sudah bekerja.

Jika masalah serupa muncul pada instalasi lain, jalankan dari root project dengan
akun yang berhak mengubah permission. Berikan Modify kepada akun Windows yang
digunakan untuk menjalankan project, hanya pada folder data yang diperlukan:

```powershell
$pocWindowsUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
icacls .\staging /grant "${pocWindowsUser}:(OI)(CI)M" /T
icacls .\l1 /grant "${pocWindowsUser}:(OI)(CI)M" /T
icacls .\working /grant "${pocWindowsUser}:(OI)(CI)M" /T
```

Jalankan tiap baris terpisah. Jika `icacls` sendiri menampilkan Access is denied,
pemilik folder atau administrator perlu memberikan izin kepada akun tersebut;
mengulang command Python tidak melewati pembatasan Windows. Tidak perlu mengubah
permission seluruh drive atau memberikan Full Control. Setelah permission benar,
ulangi generator lokal lalu trigger DAG melalui UI.

## 16. Start Airflow

```powershell
docker compose up -d
docker compose ps
docker compose logs --tail 80 airflow-init airflow-api-server airflow-scheduler airflow-dag-processor
```

Init harus exit 0. Database healthy sebelum init; scheduler menunggu init dan API
healthy. DAG processor berjalan sebagai service terpisah sesuai Airflow 3.
Buka **http://localhost:18088**, login **admin** / **airflow-demo** (atau password
`POC_ADMIN_PASSWORD` pada `.env`). Tunggu DAG processor menemukan DAG.

## 17. How to Trigger DAG

Di UI cari `poc_no_data_handling`, unpause, lalu Trigger. Atau:

```powershell
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags unpause poc_no_data_handling
docker compose exec airflow-scheduler airflow dags trigger poc_no_data_handling
docker compose exec airflow-scheduler airflow dags list-runs -d poc_no_data_handling
```

Tunggu run selesai sebelum mengganti dataset. Buka run → Graph → expand source
dan entity, lalu lihat task log dan status run. Periksa staging dan L1 pada host.
Untuk run ID tertentu, periksa state setiap task:

```powershell
docker compose exec airflow-scheduler airflow tasks states-for-dag-run poc_no_data_handling "<run_id>"
```

## 18. Testing Scenarios

Untuk tiap skenario biasa, jalankan generator dengan Python lokal di Windows
menggunakan nama scenario dari tabel, lalu trigger DAG di Airflow seperti bagian 17
dan tunggu selesai. `--reset` adalah persetujuan
eksplisit untuk mengganti enam input dummy, termasuk input gagal dari demo sebelumnya.

```powershell
python scripts/generate_dummy_data.py --scenario all_data --reset
```

| ID | Scenario / langkah | Expected DAG |
|---|---|---|
| TC01 | `all_data` | SUCCESS |
| TC02 | `motorkux_empty` | SUCCESS |
| TC03 | `astranet_empty` | SUCCESS |
| TC04 | `all_empty` | SUCCESS |
| TC05 | `partial_data` (customer dan inventory missing) | SUCCESS |
| TC06 | `header_only` (semua entity) | SUCCESS |
| TC07 | `zero_byte` (semua entity) | SUCCESS |
| TC08 | `corrupt_data` (kutip sales tidak ditutup) | FAILED |
| TC09 | `invalid_schema` (email customer hilang) | FAILED |
| TC10 | `transformation_error` (quantity bukan angka) | FAILED |
| TC11 | L1 read-only, langkah di bawah | FAILED |
| TC12 | Setelah TC01, trigger lagi tanpa generator | SUCCESS |
| TC13 | Dedicated staging permission fixture di bawah | FAILED |
| TC14 | Helper mengubah input setelah save; langkah di bawah | FAILED bila terjadi di DAG; helper membuktikan guard |

Urutan demo utama: TC01 → TC12 → TC05 → TC04 → TC06 → TC07 → TC08 → TC09 → TC10.
TC02/03 menunjukkan satu source penuh dilewati. Setelah tiap error, investigasi log
sebelum reset. Untuk TC04/06/07, bandingkan hash L1 sebelum/sesudah menggunakan
`Get-ChildItem l1 -Recurse -Filter *.csv | Get-FileHash` dan pastikan sama.

### TC11: L1 write error tanpa mengubah permission host

Pastikan tidak ada run aktif. Mount override hanya mengubah L1 scheduler menjadi
read-only; LocalExecutor menjalankan task di scheduler. L1 existing tidak dihapus:

```powershell
python scripts/generate_dummy_data.py --scenario all_data --reset
docker compose -f docker-compose.yaml -f tests/compose.readonly.yaml up -d airflow-scheduler
docker compose exec airflow-scheduler airflow dags trigger poc_no_data_handling
```

Tunggu FAILED. Check/transform SUCCESS, save FAILED, cleanup UPSTREAM_FAILED,
staging tetap ada. Pulihkan mount dengan `docker compose up -d airflow-scheduler`.

### TC13: permission denied pada fixture privat container

Windows bind mount tidak selalu mematuhi chmod Linux. Karena itu gunakan folder
`/tmp` privat container dan override POC_ROOT hanya pada scheduler:

```powershell
docker compose -f docker-compose.yaml -f tests/compose.permission.yaml up -d airflow-scheduler
docker compose exec --user 0 airflow-scheduler bash -ec 'mkdir -p /tmp/poc-permission-case/staging/motorkux /tmp/poc-permission-case/staging/astranet; chmod 755 /tmp/poc-permission-case /tmp/poc-permission-case/staging /tmp/poc-permission-case/staging/astranet; chmod 000 /tmp/poc-permission-case/staging/motorkux'
docker compose exec airflow-scheduler airflow dags trigger poc_no_data_handling
```

Tunggu FAILED pada check_data MotorkuX; tidak ada permission host diubah. Pulihkan
dengan `docker compose up -d airflow-scheduler`, yang membuat ulang container karena
environment berubah. Fixture /tmp lama ikut hilang bersama container lama.
Direktori tidak ada juga dicakup unit test dan menghasilkan FileNotFoundError.

### TC14: perubahan staging setelah disimpan

Pengujian deterministik fungsi cleanup, memakai TemporaryDirectory terpisah:

```powershell
python -m scripts.demo_cleanup_change
python -m pytest -q tests/test_no_data_handling.py -k changed
```

Helper menyiapkan data, check → transform → save → mengubah staging → cleanup;
RuntimeError wajib terjadi dan input wajib tetap ada. Ini **bukan** pengujian DAG
run. Di DAG, exception yang sama tidak ditangkap sehingga cleanup FAILED dan end
UPSTREAM_FAILED. Reproduksi race pada scheduler belum diotomasi; jangan mengklaim
TC14 sudah dijalankan di Airflow hanya berdasarkan helper/unit test.

### Unit test dan integration test Airflow

```powershell
python -m pytest -q -m "not integration"
docker compose exec airflow-scheduler python -m pytest -q -m integration
docker compose exec airflow-scheduler airflow dags list-import-errors
```

Test integration memerlukan Airflow; memeriksa import, 44 task, dependency, dan
trigger rules. Test ini belum membuktikan scheduler mengeksekusi DAG. Bukti eksekusi
harus berupa DAG run dan task states dari langkah 17–18, beserta isi filesystem.
Unit test memakai direktori temporer; tidak mengubah enam dataset awal.

## 19. Expected Results

| Task | Batch tersedia | No data | Transform error |
|---|---|---|---|
| check_data | SUCCESS | SUCCESS | SUCCESS |
| transform | SUCCESS | SKIPPED | FAILED |
| save_to_l1 | SUCCESS | SKIPPED | UPSTREAM_FAILED |
| cleanup | SUCCESS | SKIPPED | UPSTREAM_FAILED |
| no_data | SKIPPED | SUCCESS | SKIPPED |
| finish | SUCCESS | SUCCESS | UPSTREAM_FAILED |
| DAG | SUCCESS | SUCCESS | FAILED |

Untuk schema/corrupt/permission error, check_data sendiri FAILED. Entity lain tetap
dapat menyelesaikan pekerjaannya. Zero byte dan header-only tidak dihapus karena
cleanup dilewati. Existing L1 tidak disentuh pada semua jalur NO_DATA.

### Hasil aktual pada environment implementasi

- Python host 3.11.7, Pandas 2.2.3, pytest 7.4.0 yang sudah tersedia.
- `python -m compileall -q dags scripts tests`: berhasil.
- `python -m pytest -q -m "not integration"`: **30 passed, 1 deselected**.
- `python -m pytest -q`: **30 passed, 1 skipped**; Airflow tidak terpasang di host.
- Generator `all_data`: berhasil; 100/500/30/20/300/500 rows.
- `docker compose config --quiet`: berhasil (exit 0), ada warning akses Docker config.
- Kedua konfigurasi gabungan override read-only dan permission juga lolos `config --quiet`.
- `python -m scripts.demo_cleanup_change`: berhasil membuktikan perubahan staging
  menyebabkan RuntimeError dan input tetap ada; bukan bukti eksekusi DAG.
- Pada pemeriksaan awal, `docker version` tidak menemukan daemon pipe.
- Percobaan awal `docker compose build` gagal sebelum build karena akses
  `C:\Users\USER\.docker\buildx\instances` ditolak.
- Pemeriksaan Docker berikutnya dari sesi agent ditolak oleh izin akses daemon;
  hal ini tidak membuktikan Docker Desktop pada terminal pengguna tidak berjalan.
- Setelah perbaikan ACL Windows pada staging, generator lokal `all_data --reset`
  berhasil dijalankan lagi untuk keenam entity. Izin L1 dan working juga diperbaiki.
  Perubahan izin pada subfolder `logs/dag_processor` masih ditolak pada pemeriksaan
  tersebut; hal ini tidak menghalangi generator lokal.
- Pengguna mengonfirmasi alur terbaru sudah dapat dijalankan. Sesi agent belum
  memverifikasi langsung UI login, DAG import, maupun status DAG run, sehingga
  hasil tersebut tidak diklaim sebagai integration test yang telah lulus.

## 20. Acceptance Criteria

Checklist demonstrasi berikut harus diisi dari eksekusi Docker, bukan unit test saja:

- [ ] Docker service healthy, UI login berhasil, DAG terlihat tanpa import error.
- [ ] Dua source, enam entity, masing-masing branching independen.
- [ ] TC01 output benar, staging hanya hilang setelah save tervalidasi.
- [ ] TC02–07 no-data menghasilkan SKIPPED dan DAG SUCCESS; L1 existing tidak berubah.
- [ ] TC08–11/13 actual error menyebabkan DAG FAILED dan input gagal tetap tersedia.
- [ ] TC12 rerun setelah cleanup SUCCESS.
- [ ] TC14 guard gagal ketika staging berubah, input tetap tersedia.
- [ ] Log menunjukkan run ID, source/entity, paths, counts, branch, dan error.
- [x] Unit test fungsi berhasil dijalankan pada host.
- [x] Syntax, dataset awal, dan Compose configuration divalidasi.
- [ ] Seluruh langkah README direproduksi di Docker Desktop.

## 21. Error Handling

Hanya FileNotFoundError untuk file entity di direktori valid yang menjadi NO_DATA.
PermissionError, UnicodeError, csv.Error, schema salah, numeric conversion, file
berubah, dan write error tetap raise. Airflow mencatat traceback lengkap beserta
run/task context. Log operasi menggunakan Python logging dengan run_id, source,
entity, input/output path, counts, status, branch, dan cleanup. Tidak ada broad
exception yang mengubah error menjadi NO_DATA.

## 22. Cleanup Mechanism

Check merekam SHA-256, size, mtime_ns, inode dan transform memverifikasinya lagi.
Working file unik berada dalam hash run ID. Save menulis temporary file di folder
L1 yang sama, flush/fsync, validasi schema/count, `os.replace`, lalu baca/validasi
ulang. Metadata save mencatat fingerprint output. Cleanup memvalidasi output,
fingerprint L1 dan staging, serta lokasi input/temp; lalu menghapus hanya input
entity dan temporary file tersebut. Symlink/escape path ditolak.

Failure transform/save meninggalkan staging dan working file untuk investigasi.
Temporary file atomic write dibersihkan dalam finally. Direktori working yang kosong
dapat tetap ada. Tidak ada wildcard deletion, penghapusan direktori staging, atau
penghapusan L1. Semua task cleanup bergantung pada save yang sukses.

## 23. Limitations

Overwrite satu file L1 per entity adalah simulasi batch, bukan standar incremental
loading production. CSV dan Pandas dimuat di memori; tidak cocok untuk dataset besar.
Tipe numerik Pandas memadai untuk demo, bukan pembukuan keuangan presisi tinggi.
Schema memeriksa required columns, duplikasi header, dan struktur CSV; belum ada
validasi bisnis lengkap, foreign-key enforcement, atau validasi tanggal menyeluruh.

Fingerprint mendeteksi perubahan sampai pemeriksaan terakhir sebelum unlink.
Tidak ada lock terdistribusi; producer harus berhenti menulis saat batch diproses.
Perubahan sangat dekat antara verifikasi dan unlink tetap merupakan race filesystem.
Max active runs 1 mencegah dua run DAG bersaing, tetapi tidak mengunci writer eksternal.
Rerun task manual setelah cleanup sukses memerlukan regenerasi batch. Apabila
validasi setelah replace gagal, staging tetap disimpan tetapi L1 mungkin sudah baru.
Working file dari task gagal sengaja dipertahankan; tidak ada retention otomatis.
Compose, secret demo, dan SimpleAuthManager ditujukan untuk development lokal.

## 24. Future Improvements

Producer publish dengan rename/immutable batch ID; file claiming/locking; output
per batch dan manifest; incremental merge; data-quality constraints; retention
working/log; integration CI Linux yang benar-benar menjalankan seluruh skenario;
pengujian race cleanup pada scheduler; autentikasi production dan secret management.

## 25. How to Stop the Environment

```powershell
docker compose stop
# Atau menghapus container/network project ini, mempertahankan semua data:
docker compose down
```

`up -d` memulai kembali environment. Jangan menambahkan `--volumes` bila metadata
dan akun ingin dipertahankan. Bind mount staging/L1/log/working tetap ada di host.
Tidak diperlukan perintah yang menyentuh container atau volume project lain.

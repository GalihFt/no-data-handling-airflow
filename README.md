# PoC: No Data Handling pada Apache Airflow

## 1. Project Overview

PoC lokal untuk menunjukkan bahwa batch kosong dapat menghasilkan DAG sukses.
Airflow menjalankan checker langsung di server yang menyimpan CSV. Checker
menulis hasil ke JSON, lalu Airflow memvalidasi hasil sebelum memilih proses
atau skip. Enam entity berjalan secara independen.

**Satu task `check_data` per entity** menjalankan empat langkah:

| Tahap | Komponen | Tanggung jawab |
|---|---|---|
| 1. PREPARE | Di dalam check_data | Membuat identity, UUID attempt, dan alamat hasil |
| 2. CHECKER | `run_checker()` | Memeriksa CSV di staging dan menulis JSON |
| 3. READ + VALIDATE | `read_result()` | Membaca JSON lokal dan memvalidasi hasil |
| 4. BRANCH | `choose_branch()` | Memilih transform atau no_data |
Hasil check disimpan dalam satu JSON tetap per entity dan ditimpa setiap pengecekan.
Identitas run/attempt tetap diverifikasi sebelum hasil dipakai.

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
  A[Start] --> B[check_data: prepare, run, read, branch]
  B -->|NEW_DATA| C[transform]
  C --> D[save_to_l1]
  D --> E[cleanup]
  B -->|NO_DATA| F[no_data]
  E --> G[finish]
  F --> G
  G --> H[End setelah enam entity sukses]
  B -. panggil checker lokal .-> I[server_checker.py]
  I --> J[CSV staging dan JSON history]
  J -. baca JSON hasil .-> B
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

| Service | Peran |
|---|---|
| postgres | Metadata Airflow dalam named volume project |
| airflow-init | Migrasi, akun demo, dan permission direktori |
| airflow-api-server | UI dan execution API |
| airflow-scheduler | Menjalankan task, checker, dan pemrosesan CSV lewat LocalExecutor |
| airflow-dag-processor | Membaca definisi DAG |

Scheduler me-mount `staging/`, `l1/`, dan `working/` ke `/opt/airflow`.
Task memanggil checker dan fungsi transformasi langsung untuk membaca dan menulis
folder tersebut. Init menyiapkan izin folder. Folder `dags/` dan `scripts/`
menyimpan kode, sedangkan XCom menyimpan metadata dan path.

## 9. Project Structure

```text
dags/
  no_data_handling.py       # konfigurasi, fungsi task, pola pipeline, source/entity
scripts/                   # kode yang dibutuhkan workflow
  __init__.py
  server_checker.py        # identitas check, status CSV, JSON, dan pilihan cabang
  transformation.py        # operasi CSV dan safe cleanup
simulation/                # setup/demo lokal, bukan logic bisnis workflow
  __init__.py
  generate_dummy_data.py    # persiapan dummy CSV dari Windows
  demo_flow.py             # demo end-to-end tanpa Docker/Airflow
  output/<uuid>/           # data/history demo; diabaikan Git
staging/
  motorkux/{customer,sales,vehicle}.csv
  astranet/{dealer,inventory,transaction}.csv
l1/{motorkux,astranet}/
working/
  checks/<source>_<entity>.json    # hasil terbaru; ditimpa setiap check
  temp/<run-id-aman>/<source>/<entity>/  # temporary CSV; folder kosong dipangkas
logs/
tests/
  test_no_data_handling.py
  test_local_flow.py
  test_dag_integration.py
  compose.readonly.yaml
  compose.permission.yaml
Dockerfile
docker-compose.yaml
requirements.txt
pytest.ini
.env.example
.gitignore
.dockerignore
README.md
```

## 10. DAG Flow

DAG ID poc_no_data_handling; manual schedule, catchup false, max active runs 1,
retries 0, start date 2025-01-01 Asia/Jakarta. Total **38 task**: enam per entity
x enam entity, ditambah start/end. Parallelism 6.

```text
start -> [motorkux, astranet] -> end

Setiap entity:
                    check_data
                    /        \
             transform      no_data
                 |              |
             save_to_l1          |
                 |              |
              cleanup           |
                 \             /
                     finish
```

Buka dags/no_data_handling.py: konfigurasi DAG, fungsi task, pola entity yang
ditulis sekali, lalu daftar enam source/entity secara eksplisit tanpa loop.
**check_and_branch()** adalah fungsi tunggal yang menjalankan seluruh check:

| Tahap internal | Fungsi/komponen | Tugas |
|---|---|---|
| 1. Prepare | `prepare_check()` | UUID baru; simpan identity/result_file ke XCom check_attempt |
| 2. Checker | `run_checker(prepared, ROOT)` | Baca CSV lokal, cek struktur dan isi, tulis JSON |
| 3. Read + validate | `read_result(ROOT, prepared)` | Baca JSON lokal, cocokkan identitas, simpan XCom check_result |
| 4. Branch | `choose_branch(result, group_id)` | Kembalikan task ID transform atau no_data |

Buka `check_and_branch()` lalu baca dari atas ke bawah. Checker gagal jika CSV
rusak atau tidak dapat diakses. JSON yang hilang, rusak, atau salah identitas
membuat task gagal. Retry membuat UUID baru untuk pengecekan.

| Ingin memahami atau mengubah | File |
|---|---|
| Urutan task, XCom, dan dependency | `dags/no_data_handling.py` |
| Siapkan check, baca CSV, tulis dan validasi JSON, pilih cabang | `scripts/server_checker.py` |
| Parser CSV, transformasi, save, dan cleanup | `scripts/transformation.py` |

## 11. Branching Mechanism

| Kondisi | Hasil |
|---|---|
| CSV valid, ada record | JSON NEW_DATA; branch ke transform |
| File input tidak ada pada direktori valid | JSON NO_DATA; branch ke no_data |
| CSV zero byte atau header valid tanpa record | JSON NO_DATA; branch ke no_data |
| Direktori tidak ada/permission denied | Checker gagal; JSON ERROR jika dapat ditulis |
| CSV corrupt/schema salah | Checker gagal, bukan NO_DATA |
| JSON hasil hilang/kosong/rusak/identity berbeda | check_data FAILED |
| Status tidak dikenal/ERROR saat validasi | check_data FAILED |

Internal inspect_data memakai AVAILABLE; checker mengubahnya menjadi NEW_DATA
pada kontrak JSON. Branch mengembalikan ID seperti motorkux.sales.transform atau
motorkux.sales.no_data. Semua metadata task memakai return XCom, bukan key
availability lama. Metadata kecil mencakup path/count/fingerprint, bukan dataset.

### Lokasi hasil JSON: satu file tetap per entity

```text
working/checks/
  motorkux_customer.json
  motorkux_sales.json
  motorkux_vehicle.json
  astranet_dealer.json
  astranet_inventory.json
  astranet_transaction.json
```

Scheduler melihat file yang sama di `/opt/airflow/working/checks/`. Setiap entity
menimpa hanya file miliknya menggunakan temporary file unik dan os.replace.
Tidak ada penggabungan per run, daftar attempt, checks_complete, atau lock bersama.
Enam entity dapat berjalan paralel karena menulis enam file yang berbeda.

Contoh hasil (metadata fingerprint disingkat):

```json
{
  "schema_version": 1,
  "dag_id": "poc_no_data_handling",
  "run_id": "manual__...",
  "source": "motorkux",
  "entity": "customer",
  "attempt_id": "...",
  "checked_at": "2026-12-10T08:00:00+00:00",
  "status": "NEW_DATA",
  "reason": "Data available",
  "metadata": {"input_rows": 100}
}
```

UUID baru dibuat setiap eksekusi/retry check_data. Pembaca memvalidasi dag_id,
run_id, source, entity, dan attempt_id. File lama yang tertinggal ketika checker
gagal tidak diterima sebagai hasil baru. JSON hilang/kosong/rusak, identity salah,
atau status ERROR tetap membuat task FAILED, bukan NO_DATA. Batas hasil 64 KiB.

Buka task check_data -> XCom -> check_attempt untuk result_file dan attempt_id.
Key check_result berisi hasil valid; return_value berisi branch ID. Gabungkan
working/checks dengan result_file untuk melihat hasil pada host.

**Batas overwrite:** history JSON sebelumnya hilang setelah file ditimpa.
Log Airflow tetap memiliki penyimpanan tersendiri. Satu entity tidak boleh memiliki
dua checker yang bertumpang tindih; max_active_runs=1 membantu untuk DAG ini,
bukan penguncian DAG lain/pemanggilan manual. Jika overlap terjadi, identity check
mencegah keputusan salah, tetapi salah satu task dapat gagal karena hasil tertimpa.

Saat migrasi dari setup lama, selesaikan run aktif, lalu jalankan
`docker compose up -d --remove-orphans` dan trigger DAG run baru. Run lama bisa
menyimpan path container lama di XCom.

Demo tanpa Docker memakai simulation/output/<uuid>/working/checks dengan aturan
file per entity yang sama. Cleanup business data tidak menghapus hasil JSON.

## 12. Trigger Rule Explanation

`finish` memakai `none_failed_min_one_success`: menerima satu cabang SUCCESS dan
satu cabang SKIPPED; menolak FAILED maupun UPSTREAM_FAILED. Kegagalan check juga
menjalar ke finish. `end` mempunyai enam finish sebagai upstream dan memakai
`all_success`. Dengan demikian leaf task tidak menyamarkan actual failure.

| Status          | Makna                                                |
| --------------- | ---------------------------------------------------- |
| SUCCESS         | Task selesai normal, termasuk no_data                |
| SKIPPED         | Cabang tidak dipilih atau mengikuti upstream skipped |
| FAILED          | Task sendiri mengalami error                         |
| UPSTREAM_FAILED | Task tidak dijalankan karena upstream gagal          |

## 13. Dataset Description

Semua record fiktif, seed default 42, tanggal tetap, email `example.invalid`, nomor
telepon berupa penanda DUMMY. Tidak memakai identitas orang atau perusahaan nyata.

| Source   | Entity      | Baris | Kolom                                                                              |
| -------- | ----------- | ----: | ---------------------------------------------------------------------------------- |
| motorkux | customer    |   100 | customer_id, customer_name, email, phone_number, city, registration_date           |
| motorkux | sales       |   500 | sales_id, customer_id, vehicle_id, dealer_id, sales_date, quantity, unit_price     |
| motorkux | vehicle     |    30 | vehicle_id, vehicle_name, vehicle_type, brand, production_year, price              |
| astranet | dealer      |    20 | dealer_id, dealer_name, city, province, status                                     |
| astranet | inventory   |   300 | inventory_id, dealer_id, vehicle_id, snapshot_date, stock_qty, minimum_stock       |
| astranet | transaction |   500 | transaction_id, dealer_id, customer_id, transaction_date, transaction_type, amount |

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

### Upgrade dan error import simulation

Setelah memindahkan file atau mengubah mount Compose, terapkan konfigurasi baru:

```powershell
docker compose up -d --build
```

Restart saja tidak menerapkan perubahan volume mount. Jika UI menampilkan
`ModuleNotFoundError: No module named 'simulation'`, cek setelah up selesai:

```powershell
docker compose exec airflow-dag-processor python -c "import simulation; print(simulation.__file__)"
```

Hasil seharusnya `/opt/airflow/simulation/__init__.py`. Tunggu DAG processor
membaca ulang, refresh UI, lalu cek `airflow dags list-import-errors`.

## 15. Generate Dummy Data

Siapkan dataset menggunakan generator berikut. Persiapan data dilakukan menggunakan **Python di
Windows**, dari root project, tanpa perlu menjalankan generator di container.
Pastikan dependency lokal sudah dipasang seperti bagian 14. Generator tidak pernah
dijalankan otomatis oleh DAG. Siapkan batch saat tidak ada DAG run aktif:

```powershell
python -m simulation.generate_dummy_data --scenario all_data --reset
```

Jika menggunakan virtual environment opsional, ganti `python` pada command
generator dengan `.\.venv\Scripts\python`.

Command ini **hanya membuat CSV di folder staging, belum menjalankan DAG**.
Folder staging di-mount ke scheduler agar task dapat membaca CSV dan membersihkan
input setelah save berhasil. Setelah generator selesai, trigger `poc_no_data_handling`
melalui UI pada http://localhost:18088 (lihat bagian 17).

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

### Demo lokal tanpa Docker/Airflow

```powershell
python -m simulation.demo_flow --scenario all_data
python -m simulation.demo_flow --scenario all_empty
```

Demo memanggil fungsi checker dan transformasi secara langsung. Data, history,
dan hasil L1 setiap demo tersedia di `simulation/output/<uuid>/`.

### Demo No Data Handling di Kubernetes dev

Salin `namespace-dev.yaml`, `pod-dev.yaml`, `requirements.txt`, `scripts/`, dan
`simulation/` ke terminal yang memiliki akses `kubectl`. Buat namespace sekali,
lalu buat pod Python untuk demo:

```sh
kubectl create -f namespace-dev.yaml
kubectl apply -f pod-dev.yaml
NS=no-data-handling-dev
kubectl -n "$NS" wait --for=condition=Ready pod/no-data-handling-dev --timeout=120s
kubectl -n "$NS" cp --no-preserve ./scripts no-data-handling-dev:/workspace
kubectl -n "$NS" cp --no-preserve ./simulation no-data-handling-dev:/workspace
kubectl -n "$NS" cp --no-preserve ./requirements.txt no-data-handling-dev:/workspace/requirements.txt
kubectl -n "$NS" exec -it no-data-handling-dev -- sh
```

Di dalam pod, pasang dependency dari sumber paket yang dapat diakses pod. Jalankan
skenario data tersedia dan data kosong dengan simulator bawaan repo:

```sh
python -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m simulation.demo_flow --scenario all_data
.venv/bin/python -m simulation.demo_flow --scenario all_empty
```

Skenario `all_data` memproses enam entity. Demo menjalankan cleanup masing-masing
file staging setelah output L1 tersimpan dan tervalidasi. Skenario `all_empty`
mengambil jalur `no_data` untuk keenam entity. Setiap demo menyimpan hasil dan
history di `simulation/output/<uuid>/`. Untuk membuat enam CSV di `staging/`
supaya bisa diperiksa langsung, jalankan:

```sh
.venv/bin/python -m simulation.generate_dummy_data --scenario all_data
```

Pod menjalankan demo lokal. Untuk menjalankan DAG lewat scheduler Airflow, gunakan
alur Airflow pada bagian berikutnya. Pod tersedia selama satu jam dan file di
`/workspace` hilang saat pod dihapus. Jika perlu, salin hasil sebelum menghapus
namespace beserta semua resource di dalamnya:

```sh
exit
kubectl -n "$NS" cp no-data-handling-dev:/workspace/simulation/output ./output-kubernetes
kubectl delete namespace no-data-handling-dev
```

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

Siapkan scenario dari Windows, trigger DAG melalui UI/CLI, dan tunggu selesai
sebelum mengubah input. Generator hanya menyiapkan data, tidak men-trigger DAG.

```powershell
python -m simulation.generate_dummy_data --scenario all_data --reset
```

| ID | Scenario / langkah | Expected DAG |
|---|---|---|
| TC01 | all_data | SUCCESS |
| TC02 | motorkux_empty | SUCCESS |
| TC03 | astranet_empty | SUCCESS |
| TC04 | all_empty | SUCCESS |
| TC05 | partial_data (customer dan inventory missing) | SUCCESS |
| TC06 | header_only | SUCCESS |
| TC07 | zero_byte | SUCCESS |
| TC08 | corrupt_data | FAILED pada check_data |
| TC09 | invalid_schema | FAILED pada check_data |
| TC10 | transformation_error | FAILED pada transform |
| TC11 | L1 read-only override | FAILED pada save_to_l1 |
| TC12 | Setelah TC01 trigger lagi tanpa generator | SUCCESS |
| TC13 | Permission fixture server | FAILED pada check_data |
| TC14 | Staging berubah sebelum cleanup | FAILED pada cleanup |

Urutan demo: TC01 -> TC12 -> TC05 -> TC04 -> TC08 -> TC10.
Untuk no data, bandingkan hash L1 sebelum/sesudah:
`Get-ChildItem l1 -Recurse -Filter *.csv | Get-FileHash`.

### TC11: L1 write error

Tidak ada run aktif; siapkan all_data, kemudian ubah mount L1 pada scheduler:

```powershell
docker compose -f docker-compose.yaml -f tests/compose.readonly.yaml up -d airflow-scheduler
docker compose exec airflow-scheduler airflow dags trigger poc_no_data_handling
```

Tunggu FAILED; input tetap ada, cleanup tidak berjalan. Pulihkan setelah run selesai:

```powershell
docker compose up -d airflow-scheduler
```

### TC13: permission denied saat membaca staging

Gunakan fixture /tmp privat container, bukan chmod staging Windows:

```powershell
docker compose -f docker-compose.yaml -f tests/compose.permission.yaml up -d airflow-scheduler
docker compose exec --user 0 airflow-scheduler bash -ec 'mkdir -p /tmp/poc-permission-case/staging/motorkux /tmp/poc-permission-case/staging/astranet; chmod 755 /tmp/poc-permission-case /tmp/poc-permission-case/staging /tmp/poc-permission-case/staging/astranet; chmod 000 /tmp/poc-permission-case/staging/motorkux'
docker compose exec airflow-scheduler airflow dags trigger poc_no_data_handling
```

Tunggu check_data MotorkuX FAILED. Pulihkan dengan `docker compose up -d airflow-scheduler`.
Environment POC_ROOT kembali normal dan container fixture diganti.

### TC14: perubahan staging setelah save

```powershell
python -m pytest -q tests/test_local_flow.py -k cleanup_rejects_changed_staging
```

Test memakai direktori temporer: check, transform,
save, ubah staging, lalu cleanup wajib gagal. Input dan L1 tetap ada.
Ini bukan pengujian race scheduler Airflow.

### Unit test, alur lokal, dan integrasi Airflow

```powershell
python -m pytest -q -m "not integration"
python -m pytest -q tests/test_local_flow.py
docker compose exec airflow-scheduler python -m pytest -q -m integration
docker compose exec airflow-scheduler airflow dags list-import-errors
```

`test_local_flow.py` menguji checker dan pemrosesan CSV di direktori temporer.
Marker `integration` memeriksa import Airflow, 38 task, dependency, dan trigger
rule. Jalankan DAG di scheduler untuk melihat status task dan hasil file.

## 19. Expected Results

| Task | Ada data | No data | Checker gagal | Transform gagal |
|---|---|---|---|---|
| check_data | SUCCESS | SUCCESS | FAILED | SUCCESS |
| transform | SUCCESS | SKIPPED | UPSTREAM_FAILED | FAILED |
| save_to_l1 | SUCCESS | SKIPPED | UPSTREAM_FAILED | UPSTREAM_FAILED |
| cleanup | SUCCESS | SKIPPED | UPSTREAM_FAILED | UPSTREAM_FAILED |
| no_data | SKIPPED | SUCCESS | UPSTREAM_FAILED | SKIPPED |
| finish | SUCCESS | SUCCESS | UPSTREAM_FAILED | UPSTREAM_FAILED |
| DAG | SUCCESS | SUCCESS | FAILED | FAILED |

No data tidak mengubah L1 existing atau menjalankan cleanup. Kegagalan server,
JSON hilang/rusak, dan identity berbeda membuat check_data FAILED. Checker tetap
menulis history ERROR jika memungkinkan, lalu meneruskan exception.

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
- [X] Unit test fungsi berhasil dijalankan pada host.
- [X] Syntax, dataset awal, dan Compose configuration divalidasi.
- [ ] Seluruh langkah README direproduksi di Docker Desktop.

## 21. Error Handling

Pada checker server, hanya FileNotFoundError untuk file input entity di direktori
valid yang menjadi NO_DATA. JSON hasil checker hilang tetap merupakan error.
PermissionError, UnicodeError, csv.Error, schema salah, numeric conversion, file
berubah, dan write error tetap raise. Airflow mencatat traceback lengkap beserta
run/task context. Log operasi menggunakan Python logging dengan run_id, source,
entity, input/output path, counts, status, branch, dan cleanup. Tidak ada broad
exception yang mengubah error menjadi NO_DATA.

## 22. Cleanup Mechanism

Check merekam SHA-256, size, mtime_ns, inode dan transform memverifikasinya lagi.
Working file unik berada dalam working/temp/<run-id-aman>/<source>/<entity>. Save menulis temporary file di folder
L1 yang sama, flush/fsync, validasi schema/count, `os.replace`, lalu baca/validasi
ulang. Metadata save mencatat fingerprint output. Cleanup memvalidasi output,
fingerprint L1 dan staging, serta lokasi input/temp; lalu menghapus hanya input
entity dan temporary file tersebut. Symlink/escape path ditolak.

Failure transform/save meninggalkan staging dan working file untuk investigasi.
Temporary file atomic write dibersihkan dalam finally. Direktori entity/source/run temporary yang kosong dipangkas setelah cleanup
sukses; working/temp tetap tersedia. Tidak ada wildcard deletion, penghapusan direktori staging, atau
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
Rerun pemrosesan setelah cleanup memerlukan batch baru; untuk check baru, clear
check_data beserta downstream atau buat DAG run baru. Apabila
validasi setelah replace gagal, staging tetap disimpan tetapi L1 mungkin sudah baru.
Working file dari task gagal sengaja dipertahankan; tidak ada retention otomatis.
Hasil JSON hanya menyimpan check terakhir per entity. Tidak ada lock bersama;
eksekusi tumpang tindih pada entity yang sama harus dicegah oleh orchestration.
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

# PoC: No Data Handling pada Apache Airflow

## 1. Project Overview

PoC lokal untuk membuktikan bahwa batch kosong bukan kegagalan. Airflow meminta
server sumber menjalankan checker, menulis history JSON, lalu membaca dan
memvalidasi hasil sebelum memilih proses atau skip. Enam entity independen.

**Satu task `check_data` per entity**, dengan lima tahap internal berikut (terlihat di log):

| Tahap | Komponen | Tanggung jawab |
|---|---|---|
| 1. PREPARE | Di dalam check_data | Membuat identity, UUID attempt, dan alamat hasil |
| 2. CHECKER SERVER | scripts/server_checker.py | Memeriksa staging, menulis JSON, exit sukses/gagal |
| 3. RUN SERVER | Di dalam check_data | Memanggil script tahap 2 pada server simulasi |
| 4. READ + VALIDATE | Di dalam check_data | Membaca JSON exact attempt dan memvalidasi hasil |
| 5. BRANCH | Di dalam check_data | Memilih transform atau no_data |

Tahap 2 tetap berupa script server. Prepare, pemanggilan checker, pembacaan/validasi
JSON, dan keputusan cabang dijalankan oleh satu BranchPythonOperator check_data.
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
  B -. command simulasi SSH .-> I[server_checker.py]
  I --> J[CSV staging dan JSON history]
  J -. read exact attempt .-> B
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
| airflow-scheduler | LocalExecutor untuk task orchestration |
| airflow-dag-processor | Membaca definisi DAG |
| checker-server | Server sumber simulasi, menjalankan checker dan worker |

Airflow scheduler/API/DAG processor tidak me-mount staging, L1, atau working.
Checker-server me-mount folder host tersebut ke `/srv/checker`. Init juga
me-mount data untuk menyiapkan permission. Data tetap tersedia setelah restart/down.

Komunikasi memakai **HTTP privat sebagai simulasi SSH**, bukan SSH sungguhan.
`simulation/remote_client.py` mengirim command; `simulation/server.py` menjalankan
checker/worker sebagai proses Python terpisah atau membaca JSON. Port server tidak
dipublikasikan ke host. Simulator ditujukan untuk network Compose lokal dipercaya.
Komentar SIMULASI SSH menandai titik penggantian ke SSH execute/SFTP pada produksi.

Folder `dags`, `scripts`, `simulation`, dan `tests` di-mount read-only.
`PYTHONPATH=/opt/airflow` memungkinkan import package. Dependency dipasang saat
build, bukan di DAG run. Transform/save/cleanup juga dieksekusi pada server sumber.
Tidak ada DataFrame/isi dataset di XCom; hanya metadata dan path.

## 9. Project Structure

```text
dags/
  no_data_handling.py       # konfigurasi, fungsi task, pola pipeline, source/entity
scripts/                   # kode yang dibutuhkan workflow
  __init__.py
  check_protocol.py        # identity, format JSON, validasi, keputusan branch
  server_checker.py        # checker sisi server
  server_worker.py         # pemanggilan transform/save/cleanup sisi server
  transformation.py        # operasi CSV dan safe cleanup
simulation/                # setup/demo lokal, bukan logic bisnis workflow
  __init__.py
  server.py                # server HTTP pengganti SSH
  remote_client.py         # adapter komunikasi simulasi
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
  test_remote_flow.py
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

DAG PoC mengimpor adapter dari simulation agar dapat berjalan lokal. Produksi
mengganti adapter itu dengan transport SSH; server HTTP, generator, dan demo tidak
diperlukan. Helper lama demo_cleanup_change.py sudah dihapus, digantikan test TC14.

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
| 1. Prepare | check_protocol.prepare_check | UUID baru; simpan identity/result_file ke XCom check_attempt |
| 2. Checker server | scripts/server_checker.py | Script pada server, memeriksa CSV dan menulis JSON |
| 3. Run server | RemoteClient.command(run_checker) | Memanggil script tahap 2 dan menunggu exit |
| 4. Read + validate | RemoteClient.command(read_result), validate_result | Baca exact JSON, cocokkan identity/status, simpan XCom check_result |
| 5. Branch | choose_branch | Return task ID transform atau no_data |

Urutan runtime di dalam task: prepare -> panggil checker (checker menulis JSON)
-> baca/validasi hasil -> pilih cabang. Label tiap tahap ada di log check_data;
log checker ada di checker-server. Airflow tidak menampilkan task prepare/run/read
terpisah lagi. Transform dan no_data mengambil metadata dari check_result.

```mermaid
sequenceDiagram
    participant A as check_data Airflow
    participant X as XCom
    participant S as Server melalui adapter simulasi
    participant F as CSV dan JSON server
    A->>X: Simpan check_attempt baru
    A->>S: Jalankan checker dengan identity
    S->>F: Periksa CSV dan tulis JSON atomic
    S-->>A: Exit sukses atau gagal
    A->>S: Baca JSON exact attempt
    S->>F: Baca JSON
    S-->>A: Isi JSON
    A->>A: Validasi identity dan status
    A->>X: Simpan check_result
    A->>A: Return transform atau no_data
```

Error execute, JSON hilang/rusak, atau identity berbeda menggagalkan check_data.
Tidak ada fallback ke NO_DATA. Retry/clear check_data menjalankan ulang seluruh
rangkaian dan membuat UUID baru, sehingga hasil attempt lama tidak dipakai.

| Ingin memahami/mengubah | File |
|---|---|
| Fungsi check_and_branch, XCom, task dan dependency | dags/no_data_handling.py |
| Identitas, JSON, validasi dan keputusan cabang | scripts/check_protocol.py |
| Pengecekan sumber dan history ERROR | scripts/server_checker.py |
| CSV, transformasi dan safe cleanup | scripts/transformation.py |
| Eksekusi proses transform/save/cleanup | scripts/server_worker.py |
| Adapter pengganti SSH | simulation/remote_client.py |
| Server HTTP simulasi | simulation/server.py |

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

Server melihat file yang sama di `/srv/checker/working/checks/`. Setiap entity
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

Setelah upgrade, pastikan tidak ada run aktif, lalu:

```powershell
docker compose restart checker-server airflow-dag-processor
```

Gunakan DAG run baru. XCom run lama menunjuk format path sebelumnya dan tidak lagi
dipakai workflow baru. Arsip format lama dan sidecar lock dari implementasi
gabungan sudah dibersihkan; hasil terbaru berada pada enam file entity di checks.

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
Folder tersebut di-mount ke checker-server; Airflow meminta server memeriksanya
melalui adapter simulasi. Setelah generator selesai, trigger `poc_no_data_handling` melalui UI pada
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

### Demo lima tahap tanpa Docker/Airflow

```powershell
python -m simulation.demo_flow --scenario all_data
python -m simulation.demo_flow --scenario all_empty
```

Demo memakai server HTTP loopback dan child process sungguhan. Data terisolasi di
simulation/output/<uuid>; staging utama tidak diubah. History/L1 dipertahankan.
Ini integration simulator, bukan eksekusi DAG scheduler Airflow.

## 16. Start Airflow

```powershell
docker compose up -d
docker compose ps
docker compose logs --tail 80 checker-server airflow-init airflow-api-server airflow-scheduler airflow-dag-processor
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

Tidak ada run aktif; siapkan all_data, kemudian ubah mount hanya checker-server:

```powershell
docker compose -f docker-compose.yaml -f tests/compose.readonly.yaml up -d checker-server
docker compose exec airflow-scheduler airflow dags trigger poc_no_data_handling
```

Tunggu FAILED; input tetap ada, cleanup tidak berjalan. Pulihkan setelah run selesai:

```powershell
docker compose up -d checker-server
```

### TC13: permission denied di server simulasi

Gunakan fixture /tmp privat container, bukan chmod staging Windows:

```powershell
docker compose -f docker-compose.yaml -f tests/compose.permission.yaml up -d checker-server
docker compose exec --user 0 checker-server bash -ec 'mkdir -p /tmp/poc-permission-case/staging/motorkux /tmp/poc-permission-case/staging/astranet; chmod 755 /tmp/poc-permission-case /tmp/poc-permission-case/staging /tmp/poc-permission-case/staging/astranet; chmod 000 /tmp/poc-permission-case/staging/motorkux'
docker compose exec airflow-scheduler airflow dags trigger poc_no_data_handling
```

Tunggu check_data MotorkuX FAILED. Pulihkan dengan `docker compose up -d checker-server`.
Environment POC_SERVER_ROOT kembali normal dan container fixture diganti.

### TC14: perubahan staging setelah save

```powershell
python -m pytest -q tests/test_remote_flow.py -k remote_cleanup_rejects_changed_staging
```

Test memakai direktori temporer dan command worker server: check, transform,
save, ubah staging, lalu cleanup wajib gagal. Input dan L1 tetap ada.
Ini bukan pengujian race scheduler Airflow.

### Unit, integration simulator, dan integration Airflow

```powershell
python -m pytest -q -m "not integration"
python -m pytest -q tests/test_remote_flow.py
docker compose exec airflow-scheduler python -m pytest -q -m integration
docker compose exec airflow-scheduler airflow dags list-import-errors
```

Test remote_flow benar-benar memakai HTTP lokal dan subprocess server. Marker
integration memeriksa import Airflow, 38 task, dependency dan trigger rule, bukan
menjalankan scheduler DAG. Eksekusi DAG harus dibuktikan melalui run/task states
serta filesystem. Test menggunakan direktori temporer, bukan staging utama.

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
menulis history ERROR jika memungkinkan sebelum exit nonzero.

### Hasil verifikasi yang sudah dijalankan pada sesi implementasi

- Host: Python 3.11.7, Pandas 2.2.3, pytest 7.4.0 yang sudah tersedia.
- Pengujian setelah overwrite JSON per entity: **46 passed, 1 skipped**. Skipped adalah
  test import Airflow karena Airflow tidak terpasang di host.
- Syntax modul dan konfigurasi Compose utama serta dua override lolos validasi.
- Demo all_data: enam cabang transform dan enam cleanup sukses; all_empty: enam
  cabang no-data; corrupt_data: exit gagal sesuai harapan, lima entity lain selesai.
- Pengujian lokal tersebut bukan bukti eksekusi scheduler. Akses Docker daemon
  dari sesi agent ditolak; import/UI/run versi terbaru belum diverifikasi langsung
  oleh agent. Pengguna sudah dapat melihat history pada working/checks.
- Perbaikan ACL staging/L1/working pada workspace sebelumnya memungkinkan generator
  lokal berjalan. Tidak perlu mengulang perubahan izin jika sudah berfungsi.

Callable check_and_branch juga dicoba langsung dengan server simulator: data ada
memilih transform, data kosong memilih no_data, metadata XCom sesuai, dan setiap
eksekusi mendapat UUID baru. Ini belum merupakan eksekusi scheduler Airflow.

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
eksekusi tumpang tindih pada entity yang sama harus dicegah oleh orchestration. HTTP simulasi bukan SSH dan tidak
menguji autentikasi SSH/network produksi. Compose, secret demo, dan
SimpleAuthManager ditujukan untuk development lokal.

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

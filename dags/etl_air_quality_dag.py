from datetime import datetime, timedelta, timezone
import os
import pandas as pd
import sqlalchemy
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="etl_air_quality_indonesia",
    default_args=default_args,
    description="Pipeline ETL Air Quality Index Indonesia (Dengan Pembeda Data Load vs Verified)",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["etl", "air_quality", "uas_data_engineering", "kelompok_1"],
)

VALID_AQI_LABELS = [
    "Baik",
    "Sedang",
    "Tidak Sehat Kelompok Sensitif",
    "Tidak Sehat",
    "Sangat Tidak Sehat",
    "Berbahaya",
]


def is_airflow_container():
    """Deteksi apakah kode berjalan di dalam container Docker Airflow."""
    return os.path.exists(os.path.join(os.sep, "opt", "airflow", "data"))


def get_base_dirs():
    """Helper untuk mendeteksi path direktori di dalam Docker maupun host lokal."""
    base_dir = os.path.join(os.sep, "opt", "airflow", "data")
    if not os.path.exists(base_dir):
        base_dir = "data"

    raw_dir = os.path.join(base_dir, "raw")
    load_dir = os.path.join(base_dir, "load")
    verified_dir = os.path.join(base_dir, "verified")
    processed_dir = os.path.join(base_dir, "processed")

    for d in [raw_dir, load_dir, verified_dir, processed_dir]:
        os.makedirs(d, exist_ok=True)

    return base_dir, raw_dir, load_dir, verified_dir, processed_dir


def get_postgres_engine():
    """Membuat koneksi SQLAlchemy engine ke PostgreSQL Warehouse."""
    db_url = sqlalchemy.engine.URL.create(
        drivername="postgresql+psycopg",
        username="airflow",
        password="airflow",
        host="postgres",
        port=5432,
        database="airflow",
    )
    return sqlalchemy.create_engine(db_url)


def write_tables_to_engine(engine, daily_df, summary_df, daily_table, summary_table):
    """Menulis tabel harian dan ringkasan provinsi secara idempoten lalu menutup engine."""
    try:
        daily_df.to_sql(
            name=daily_table,
            con=engine,
            if_exists="replace",
            index=False,
            chunksize=5000,
        )
        summary_df.to_sql(
            name=summary_table,
            con=engine,
            if_exists="replace",
            index=False,
        )
    finally:
        engine.dispose()


def drop_table_if_exists(engine, table_names):
    """Menghapus tabel staging/verified lama agar status warehouse tetap sinkron."""
    try:
        with engine.begin() as conn:
            for tbl in table_names:
                conn.execute(sqlalchemy.text(f"DROP TABLE IF EXISTS {tbl}"))
    finally:
        engine.dispose()


def remove_files_if_exist(file_paths):
    """Menghapus file lama jika ada."""
    for path in file_paths:
        if os.path.exists(path):
            os.remove(path)


def clear_stale_verified_artifacts(verified_dir, main_engine):
    """Membersihkan artefak verified dari run sebelumnya saat proses Load baru dimulai."""
    remove_files_if_exist([
        os.path.join(verified_dir, "air_quality_daily_verified.csv"),
        os.path.join(verified_dir, "air_quality_province_summary_verified.csv"),
        os.path.join(verified_dir, "air_quality_warehouse_verified.db"),
    ])
    drop_table_if_exists(
        main_engine,
        ["air_quality_daily_verified", "air_quality_province_summary_verified"],
    )


def clear_stale_failure_artifacts(load_dir):
    """Membersihkan catatan kegagalan verifikasi lama di folder data/load/."""
    remove_files_if_exist([
        os.path.join(load_dir, "air_quality_daily_failed_verify.csv"),
        os.path.join(load_dir, "verification_failed_report.txt"),
    ])


def record_verification_failure(load_dir, df_failed, reason):
    """Menyimpan CSV data yang gagal verifikasi beserta alasan kegagalan ke data/load/."""
    os.makedirs(load_dir, exist_ok=True)
    failed_csv = os.path.join(load_dir, "air_quality_daily_failed_verify.csv")
    failed_report = os.path.join(load_dir, "verification_failed_report.txt")
    failed_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    if df_failed is not None and len(df_failed) > 0:
        out_df = df_failed.copy()
        out_df["verification_status"] = "FAILED_VERIFICATION"
        out_df.to_csv(failed_csv, index=False)

    with open(failed_report, "w", encoding="utf-8") as f:
        f.write(f"Waktu Gagal Verifikasi : {failed_ts}\n")
        f.write(f"Alasan Kegagalan       : {reason}\n")
        f.write(f"Jumlah Baris Terdampak : {len(df_failed) if df_failed is not None else 0}\n")


def extract_air_quality_data():
    """FUNGSI 1: Ekstraksi dan Validasi Masukan Data Raw."""
    print("=" * 65)
    print(">>> [STEP 1 / FUNGSI 1] MEMASUKKAN & MEMVALIDASI DATA RAW <<<")
    print("=" * 65)

    _, raw_dir, _, _, _ = get_base_dirs()
    source_path = os.path.join(raw_dir, "idn_air_quality_daily.csv")

    if not os.path.exists(source_path):
        raise FileNotFoundError(f"[ERROR] File raw data tidak ditemukan di: {source_path}")

    df = pd.read_csv(source_path)
    required_cols = [
        "city", "province", "island", "date",
        "pm2_5_mean", "pm2_5_max", "pm10_mean",
        "us_aqi_mean", "us_aqi_max", "hours", "exceeds_who_pm25",
    ]

    for col in required_cols:
        if col not in df.columns:
            raise KeyError(f"[ERROR] Kolom wajib tidak ditemukan pada raw data: {col}")

    total_records = len(df)
    if total_records == 0:
        raise ValueError("[ERROR] Dataset raw kosong")

    print(f"[OK] Step 1 Selesai: Berhasil mengekstrak {total_records:,} baris dari {source_path}")
    print(f"[OK] Total Kolom Terbaca: {len(df.columns)} kolom.")
    return total_records


def transform_air_quality_data():
    """Transformasi, Pembersihan, dan Klasifikasi Kategori AQI."""
    print("=" * 65)
    print(">>> [TRANSFORM] PEMBERSIHAN DATA & PERHITUNGAN INDEKS AQI <<<")
    print("=" * 65)

    _, raw_dir, _, _, processed_dir = get_base_dirs()
    source_path = os.path.join(raw_dir, "idn_air_quality_daily.csv")
    df = pd.read_csv(source_path)

    # Imputasi missing values dengan median kota
    city_median_mean = df.groupby("city")["us_aqi_mean"].transform("median")
    city_median_max = df.groupby("city")["us_aqi_max"].transform("median")
    df["us_aqi_mean"] = df["us_aqi_mean"].fillna(city_median_mean).bfill()
    df["us_aqi_max"] = df["us_aqi_max"].fillna(city_median_max).bfill()

    # Standardisasi format temporal
    df["date"] = pd.to_datetime(df["date"])
    df["year"] = df["date"].dt.year
    df["month"] = df["date"].dt.month
    df["quarter"] = df["date"].dt.quarter
    df["date"] = df["date"].dt.strftime("%Y-%m-%d")

    # Klasifikasi Kategori AQI Standar (batas atas inf agar tidak menghasilkan NaN)
    aqi_bins = [0, 50, 100, 150, 200, 300, float("inf")]
    df["aqi_category"] = pd.cut(
        df["us_aqi_mean"], bins=aqi_bins, labels=VALID_AQI_LABELS, include_lowest=True
    ).astype(str)

    df["is_severe_pollution"] = df["us_aqi_mean"].ge(150)
    df["pm2_5_mean"] = df["pm2_5_mean"].round(2)
    df["pm2_5_max"] = df["pm2_5_max"].round(2)
    df["pm10_mean"] = df["pm10_mean"].round(2)
    df["us_aqi_mean"] = df["us_aqi_mean"].round(2)
    df["us_aqi_max"] = df["us_aqi_max"].round(2)

    # Agregasi Ringkasan Provinsi
    summary_df = (
        df.groupby(["province", "island", "year"])
        .agg(
            total_observations=("city", "count"),
            avg_pm2_5=("pm2_5_mean", "mean"),
            max_pm2_5=("pm2_5_max", "max"),
            avg_aqi=("us_aqi_mean", "mean"),
            max_aqi=("us_aqi_max", "max"),
            who_exceed_days=("exceeds_who_pm25", "sum"),
        )
        .reset_index()
    )
    summary_df["who_exceed_ratio"] = (
        summary_df["who_exceed_days"].div(summary_df["total_observations"]).round(4)
    )
    summary_df["avg_pm2_5"] = summary_df["avg_pm2_5"].round(2)
    summary_df["avg_aqi"] = summary_df["avg_aqi"].round(2)

    clean_path = os.path.join(processed_dir, "clean_air_quality_daily.csv")
    summary_path = os.path.join(processed_dir, "air_quality_province_summary.csv")
    df.to_csv(clean_path, index=False)
    summary_df.to_csv(summary_path, index=False)

    print(f"[OK] Transform Selesai: {len(df):,} baris siap untuk proses Load.")
    return len(df)


def load_data_to_warehouse():
    """
    FUNGSI 2: Menyimpan Data Load (Data Masuk ke Warehouse dengan status LOADED_UNVERIFIED).
    Luaran CSV yang belum sampai tahap verify disimpan ke folder data/load/.
    """
    print("=" * 65)
    print(">>> [STEP 2 / FUNGSI 2] MENYIMPAN DATA LOAD (STATUS: UNVERIFIED) <<<")
    print("=" * 65)

    _, _, load_dir, verified_dir, processed_dir = get_base_dirs()
    clean_path = os.path.join(processed_dir, "clean_air_quality_daily.csv")
    summary_path = os.path.join(processed_dir, "air_quality_province_summary.csv")

    if not os.path.exists(clean_path) or not os.path.exists(summary_path):
        raise FileNotFoundError("[ERROR] Hasil transform belum tersedia. Jalankan transform terlebih dahulu.")

    sqlite_main = os.path.join(processed_dir, "air_quality_warehouse.db")
    main_engine = sqlalchemy.create_engine(f"sqlite:///{sqlite_main}")

    # Bersihkan artefak verified & failure report lama agar run baru bersih
    clear_stale_verified_artifacts(verified_dir, main_engine)
    clear_stale_failure_artifacts(load_dir)

    df = pd.read_csv(clean_path)
    summary_df = pd.read_csv(summary_path)

    load_timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    # 1. Tambahkan Metadata Status Verifikasi pada Data Load
    df["verification_status"] = "LOADED_UNVERIFIED"
    df["loaded_at"] = load_timestamp
    df["verified_at"] = None

    summary_df["verification_status"] = "LOADED_UNVERIFIED"
    summary_df["loaded_at"] = load_timestamp
    summary_df["verified_at"] = None

    # 2. Simpan Luaran CSV Data Load (belum diverifikasi) ke folder data/load/
    load_csv_daily = os.path.join(load_dir, "air_quality_daily_load_unverified.csv")
    load_csv_summary = os.path.join(load_dir, "air_quality_province_summary_load_unverified.csv")
    df.to_csv(load_csv_daily, index=False)
    summary_df.to_csv(load_csv_summary, index=False)

    # 3. Simpan ke Database SQLite Staging Khusus Data Load (data/load/)
    load_sqlite_path = os.path.join(load_dir, "air_quality_staging_load.db")
    write_tables_to_engine(
        sqlalchemy.create_engine(f"sqlite:///{load_sqlite_path}"),
        df,
        summary_df,
        "air_quality_daily_load",
        "air_quality_province_summary_load",
    )

    # 4. Simpan ke SQLite lokal utama (tabel utama + tabel staging load)
    write_tables_to_engine(
        sqlalchemy.create_engine(f"sqlite:///{sqlite_main}"),
        df,
        summary_df,
        "air_quality_daily",
        "air_quality_province_summary",
    )
    write_tables_to_engine(
        sqlalchemy.create_engine(f"sqlite:///{sqlite_main}"),
        df,
        summary_df,
        "air_quality_daily_load",
        "air_quality_province_summary_load",
    )

    # 5. Simpan ke PostgreSQL Warehouse (Wajib berhasil saat dijalankan di Docker Airflow)
    try:
        drop_table_if_exists(
            get_postgres_engine(),
            ["air_quality_daily_verified", "air_quality_province_summary_verified"],
        )
        write_tables_to_engine(
            get_postgres_engine(),
            df,
            summary_df,
            "air_quality_daily",
            "air_quality_province_summary",
        )
        write_tables_to_engine(
            get_postgres_engine(),
            df,
            summary_df,
            "air_quality_daily_load",
            "air_quality_province_summary_load",
        )
        print("[OK] Data Load berhasil dimuat ke PostgreSQL Warehouse (Status: LOADED_UNVERIFIED)")
    except Exception as e:
        if is_airflow_container():
            raise RuntimeError(f"[ERROR] Gagal memuat data load ke PostgreSQL Warehouse: {e}") from e
        print(f"[WARN] Menjalankan di luar Docker, PostgreSQL dilewati: {e}")

    print(f"[OK] Step 2 Selesai: File CSV data load tersimpan di: {load_csv_daily}")
    print(f"[OK] Database staging tersimpan di: {load_sqlite_path}")
    print(f"[INFO] Status saat ini: {len(df):,} baris data berstatus 'LOADED_UNVERIFIED' (Belum diverifikasi).")
    return len(df)


def verify_warehouse_data():
    """
    FUNGSI 3: Memvalidasi Kualitas Data & Membedakan Data yang Terverifikasi.
    Jika lolos, status menjadi VERIFIED dan disimpan ke data/verified/.
    Jika gagal, laporan & CSV data gagal disimpan di data/load/ dan task berstatus FAILED.
    """
    print("=" * 65)
    print(">>> [STEP 3 / FUNGSI 3] VERIFIKASI DATA (MENGUBAH KE STATUS VERIFIED) <<<")
    print("=" * 65)

    _, _, load_dir, verified_dir, processed_dir = get_base_dirs()
    sqlite_main = os.path.join(processed_dir, "air_quality_warehouse.db")
    load_sqlite_path = os.path.join(load_dir, "air_quality_staging_load.db")
    load_csv_daily = os.path.join(load_dir, "air_quality_daily_load_unverified.csv")

    if not os.path.exists(sqlite_main) or not os.path.exists(load_sqlite_path) or not os.path.exists(load_csv_daily):
        reason = "Berkas atau database hasil Step 2 (data/load/) tidak ditemukan."
        record_verification_failure(load_dir, None, reason)
        raise FileNotFoundError(f"[ERROR] Verifikasi Gagal: {reason}")

    main_engine = sqlalchemy.create_engine(f"sqlite:///{sqlite_main}")
    load_engine = sqlalchemy.create_engine(f"sqlite:///{load_sqlite_path}")
    try:
        df_loaded = pd.read_sql("SELECT * FROM air_quality_daily", con=main_engine)
        summary_loaded = pd.read_sql("SELECT * FROM air_quality_province_summary", con=main_engine)
        staging_count = pd.read_sql(
            "SELECT COUNT(1) AS cnt FROM air_quality_daily_load", con=load_engine
        )["cnt"].iloc[0]
    finally:
        main_engine.dispose()
        load_engine.dispose()

    total_records = len(df_loaded)
    if total_records == 0:
        reason = "Tidak ada data load yang ditemukan untuk diverifikasi."
        record_verification_failure(load_dir, df_loaded, reason)
        raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")

    # 2. Uji Integritas Data (Quality Check Rules)
    print("[1/5] Memeriksa rekonsiliasi jumlah baris staging load vs warehouse...")
    if total_records != int(staging_count):
        reason = f"Jumlah baris warehouse ({total_records}) tidak cocok dengan staging load ({staging_count})."
        record_verification_failure(load_dir, df_loaded, reason)
        raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")

    invalid_status_rows = df_loaded[df_loaded["verification_status"] != "LOADED_UNVERIFIED"]
    if len(invalid_status_rows) > 0:
        reason = f"Ditemukan {len(invalid_status_rows)} baris dengan status awal bukan LOADED_UNVERIFIED."
        record_verification_failure(load_dir, invalid_status_rows, reason)
        raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")
    print(f"      -> Lolos: {total_records:,} baris cocok & berstatus awal LOADED_UNVERIFIED.")

    print("[2/5] Memeriksa kelengkapan nilai kolom kritis & validitas kategori...")
    critical_cols = [
        "city", "province", "island", "date",
        "pm2_5_mean", "pm2_5_max", "pm10_mean",
        "us_aqi_mean", "us_aqi_max", "hours",
        "exceeds_who_pm25", "aqi_category",
    ]
    for col in critical_cols:
        null_rows = df_loaded[df_loaded[col].isnull()]
        if len(null_rows) > 0:
            reason = f"Ditemukan {len(null_rows)} nilai null pada kolom {col}."
            record_verification_failure(load_dir, null_rows, reason)
            raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")

    invalid_cat = df_loaded[~df_loaded["aqi_category"].isin(VALID_AQI_LABELS)]
    if len(invalid_cat) > 0:
        reason = f"Ditemukan {len(invalid_cat)} kategori AQI tidak valid."
        record_verification_failure(load_dir, invalid_cat, reason)
        raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")
    print("      -> Lolos: Tidak ada null pada kolom kritis & seluruh kategori AQI valid.")

    print("[3/5] Memeriksa rentang logis data & keunikan kunci (Range & Duplicate Check)...")
    for num_col in ["us_aqi_mean", "us_aqi_max", "pm2_5_mean", "pm2_5_max", "pm10_mean"]:
        neg_rows = df_loaded[df_loaded[num_col] < 0]
        if len(neg_rows) > 0:
            reason = f"Ditemukan {len(neg_rows)} baris bernilai negatif pada kolom {num_col}."
            record_verification_failure(load_dir, neg_rows, reason)
            raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")

    dup_mask = df_loaded.duplicated(subset=["city", "date"], keep=False)
    if dup_mask.any():
        dup_rows = df_loaded[dup_mask]
        reason = f"Ditemukan {int(df_loaded.duplicated(subset=['city', 'date']).sum())} duplikasi (city, date)."
        record_verification_failure(load_dir, dup_rows, reason)
        raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")
    print("      -> Lolos: Seluruh metrik non-negatif & 0 duplikasi observasi harian.")

    print("[4/5] Memeriksa konsistensi agregasi provinsi...")
    if len(summary_loaded) == 0:
        reason = "Tabel ringkasan provinsi kosong."
        record_verification_failure(load_dir, df_loaded, reason)
        raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")
    if summary_loaded["total_observations"].sum() != total_records:
        reason = "Total observasi pada tabel agregasi tidak cocok dengan tabel harian."
        record_verification_failure(load_dir, df_loaded, reason)
        raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")
    print(f"      -> Lolos: {len(summary_loaded)} entitas agregasi provinsi terverifikasi.")

    print("[5/5] Memeriksa sinkronisasi PostgreSQL Warehouse...")
    if is_airflow_container():
        pg_engine = get_postgres_engine()
        try:
            with pg_engine.connect() as conn:
                pg_count = conn.execute(sqlalchemy.text("SELECT COUNT(1) FROM air_quality_daily")).scalar()
            if pg_count != total_records:
                reason = f"Jumlah baris PostgreSQL ({pg_count}) tidak sinkron dengan SQLite ({total_records})."
                record_verification_failure(load_dir, df_loaded, reason)
                raise ValueError(f"[ERROR] Verifikasi Gagal: {reason}")
            print(f"      -> Lolos: PostgreSQL Warehouse sinkron ({pg_count:,} baris).")
        finally:
            pg_engine.dispose()
    else:
        print("      -> Dilewati (berjalan di luar container Docker Airflow).")

    # Bersihkan catatan kegagalan lama jika seluruh pengecekan lolos
    clear_stale_failure_artifacts(load_dir)

    # 3. Lolos Verifikasi -> Update Status Menjadi VERIFIED
    verify_timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    df_loaded["verification_status"] = "VERIFIED"
    df_loaded["verified_at"] = verify_timestamp

    summary_loaded["verification_status"] = "VERIFIED"
    summary_loaded["verified_at"] = verify_timestamp

    # 4. Simpan Berkas Fisik Khusus Data yang SUDAH TERVERIFIKASI ke data/verified/
    verified_csv_daily = os.path.join(verified_dir, "air_quality_daily_verified.csv")
    verified_csv_summary = os.path.join(verified_dir, "air_quality_province_summary_verified.csv")
    df_loaded.to_csv(verified_csv_daily, index=False)
    summary_loaded.to_csv(verified_csv_summary, index=False)

    # 5. Simpan ke Database SQLite Produksi Terverifikasi (data/verified/)
    verified_sqlite_path = os.path.join(verified_dir, "air_quality_warehouse_verified.db")
    write_tables_to_engine(
        sqlalchemy.create_engine(f"sqlite:///{verified_sqlite_path}"),
        df_loaded,
        summary_loaded,
        "air_quality_daily_verified",
        "air_quality_province_summary_verified",
    )

    # 6. Update status di SQLite Utama (tabel utama + tabel verified)
    write_tables_to_engine(
        sqlalchemy.create_engine(f"sqlite:///{sqlite_main}"),
        df_loaded,
        summary_loaded,
        "air_quality_daily",
        "air_quality_province_summary",
    )
    write_tables_to_engine(
        sqlalchemy.create_engine(f"sqlite:///{sqlite_main}"),
        df_loaded,
        summary_loaded,
        "air_quality_daily_verified",
        "air_quality_province_summary_verified",
    )

    # 7. Update status di PostgreSQL Warehouse
    try:
        write_tables_to_engine(
            get_postgres_engine(),
            df_loaded,
            summary_loaded,
            "air_quality_daily",
            "air_quality_province_summary",
        )
        write_tables_to_engine(
            get_postgres_engine(),
            df_loaded,
            summary_loaded,
            "air_quality_daily_verified",
            "air_quality_province_summary_verified",
        )
        print("[OK] Status data di PostgreSQL Warehouse telah diperbarui menjadi 'VERIFIED'.")
    except Exception as e:
        if is_airflow_container():
            raise RuntimeError(f"[ERROR] Gagal memperbarui status VERIFIED di PostgreSQL: {e}") from e
        print(f"[WARN] Menjalankan di luar Docker, PostgreSQL sync dilewati: {e}")

    print("=" * 65)
    print("[OK] VERIFIKASI SUKSES 100%!")
    print("[OK] Status Berubah: 'LOADED_UNVERIFIED' ===> 'VERIFIED'")
    print(f"[OK] File Data Terverifikasi : {verified_csv_daily}")
    print(f"[OK] Database Terverifikasi  : {verified_sqlite_path}")
    print(f"[OK] Waktu Verifikasi        : {verify_timestamp}")
    print(f"[OK] Total Data Terverifikasi: {total_records:,} baris.")
    print("=" * 65)
    return total_records


task_extract = PythonOperator(
    task_id="extract_raw_data",
    python_callable=extract_air_quality_data,
    dag=dag,
)

task_transform = PythonOperator(
    task_id="transform_air_quality_data",
    python_callable=transform_air_quality_data,
    dag=dag,
)

task_load = PythonOperator(
    task_id="load_data_to_warehouse",
    python_callable=load_data_to_warehouse,
    dag=dag,
)

task_verify = PythonOperator(
    task_id="verify_warehouse_data",
    python_callable=verify_warehouse_data,
    dag=dag,
)

task_extract.set_downstream(task_transform)
task_transform.set_downstream(task_load)
task_load.set_downstream(task_verify)

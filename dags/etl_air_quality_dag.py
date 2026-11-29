from datetime import datetime, timedelta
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
    description="Pipeline ETL Air Quality Index Indonesia (Dengan Pembeda Data Loaded vs Verified)",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["etl", "air_quality", "uas_data_engineering", "kelompok_1"],
)

def get_base_dirs():
    """Helper untuk mendeteksi path direktori di dalam Docker maupun host lokal"""
    base_dir = os.path.join(os.sep, "opt", "airflow", "data")
    if not os.path.exists(base_dir):
        base_dir = "data"
    
    raw_dir = os.path.join(base_dir, "raw")
    loaded_dir = os.path.join(base_dir, "loaded")
    verified_dir = os.path.join(base_dir, "verified")
    processed_dir = os.path.join(base_dir, "processed")
    
    for d in [raw_dir, loaded_dir, verified_dir, processed_dir]:
        os.makedirs(d, exist_ok=True)
        
    return base_dir, raw_dir, loaded_dir, verified_dir, processed_dir

def extract_air_quality_data():
    """FUNGSI 1: Ekstraksi dan Validasi Masukan Data Raw"""
    print("=" * 65)
    print(">>> [STEP 1 / FUNGSI 1] MEMASUKKAN & MEMVALIDASI DATA RAW <<<")
    print("=" * 65)
    
    base_dir, raw_dir, _, _, _ = get_base_dirs()
    source_path = os.path.join(raw_dir, "idn_air_quality_daily.csv")
    
    if not os.path.exists(source_path):
        raise FileNotFoundError(f"[ERROR] File raw data tidak ditemukan di: {source_path}")
        
    df = pd.read_csv(source_path)
    required_cols = [
        "city", "province", "island", "date",
        "pm2_5_mean", "pm2_5_max", "pm10_mean",
        "us_aqi_mean", "us_aqi_max", "hours", "exceeds_who_pm25"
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
    """Transformasi, Pembersihan, dan Klasifikasi Kategori AQI"""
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

    # Klasifikasi Kategori AQI Standar
    aqi_bins = [0, 50, 100, 150, 200, 300, 5000]
    aqi_labels = [
        "Baik", "Sedang", "Tidak Sehat Kelompok Sensitif",
        "Tidak Sehat", "Sangat Tidak Sehat", "Berbahaya"
    ]
    df["aqi_category"] = pd.cut(
        df["us_aqi_mean"], bins=aqi_bins, labels=aqi_labels, include_lowest=True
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

    # Simpan sementara ke processed
    clean_path = os.path.join(processed_dir, "clean_air_quality_daily.csv")
    summary_path = os.path.join(processed_dir, "air_quality_province_summary.csv")
    df.to_csv(clean_path, index=False)
    summary_df.to_csv(summary_path, index=False)
    
    print(f"[OK] Transform Selesai: {len(df):,} baris siap untuk proses Load.")
    return len(df)

def load_data_to_warehouse():
    """
    FUNGSI 2: Menyimpan Data Load (Data Masuk ke Warehouse dengan status LOADED_UNVERIFIED).
    Data fisik disimpan ke folder data/loaded/ dan ditandai statusnya di database.
    """
    print("=" * 65)
    print(">>> [STEP 2 / FUNGSI 2] MENYIMPAN DATA LOAD (STATUS: UNVERIFIED) <<<")
    print("=" * 65)
    
    _, _, loaded_dir, _, processed_dir = get_base_dirs()
    clean_path = os.path.join(processed_dir, "clean_air_quality_daily.csv")
    summary_path = os.path.join(processed_dir, "air_quality_province_summary.csv")

    df = pd.read_csv(clean_path)
    summary_df = pd.read_csv(summary_path)

    load_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # 1. Tambahkan Metadata Status Verifikasi pada Data Load
    df["verification_status"] = "LOADED_UNVERIFIED"
    df["loaded_at"] = load_timestamp
    df["verified_at"] = None

    summary_df["verification_status"] = "LOADED_UNVERIFIED"
    summary_df["loaded_at"] = load_timestamp
    summary_df["verified_at"] = None

    # 2. Simpan Salinan Fisik Khusus Data Load ke folder data/loaded/
    loaded_csv_daily = os.path.join(loaded_dir, "air_quality_daily_loaded_unverified.csv")
    loaded_csv_summary = os.path.join(loaded_dir, "air_quality_province_summary_loaded_unverified.csv")
    df.to_csv(loaded_csv_daily, index=False)
    summary_df.to_csv(loaded_csv_summary, index=False)

    # 3. Simpan ke Database SQLite Staging Khusus Data Load (data/loaded/)
    loaded_sqlite_path = os.path.join(loaded_dir, "air_quality_staging_loaded.db")
    loaded_sqlite_engine = sqlalchemy.create_engine(f"sqlite:///{loaded_sqlite_path}")
    df.to_sql(name="air_quality_daily_loaded", con=loaded_sqlite_engine, if_exists="replace", index=False, chunksize=5000)
    summary_df.to_sql(name="air_quality_province_summary_loaded", con=loaded_sqlite_engine, if_exists="replace", index=False)

    # 4. Simpan ke PostgreSQL Warehouse (Tabel Staging & Utama berstatus LOADED_UNVERIFIED)
    try:
        db_url = sqlalchemy.engine.URL.create(
            drivername="postgresql+psycopg",
            username="airflow",
            password="airflow",
            host="postgres",
            port=5432,
            database="airflow",
        )
        engine = sqlalchemy.create_engine(db_url)
        df.to_sql(name="air_quality_daily", con=engine, if_exists="replace", index=False, chunksize=5000)
        summary_df.to_sql(name="air_quality_province_summary", con=engine, if_exists="replace", index=False)
        print("[OK] Data Load berhasil dimuat ke PostgreSQL Warehouse (Status: LOADED_UNVERIFIED)")
    except Exception as e:
        print(f"[WARN] PostgreSQL belum aktif, data load tersimpan via SQLite: {e}")

    # 5. Simpan juga ke SQLite lokal utama
    sqlite_main = os.path.join(processed_dir, "air_quality_warehouse.db")
    main_engine = sqlalchemy.create_engine(f"sqlite:///{sqlite_main}")
    df.to_sql(name="air_quality_daily", con=main_engine, if_exists="replace", index=False, chunksize=5000)
    summary_df.to_sql(name="air_quality_province_summary", con=main_engine, if_exists="replace", index=False)

    print(f"[OK] Step 2 Selesai: Berkas data load tersimpan di: {loaded_csv_daily}")
    print(f"[OK] Database staging tersimpan di: {loaded_sqlite_path}")
    print(f"[INFO] Status saat ini: {len(df):,} baris data berstatus 'LOADED_UNVERIFIED' (Belum diverifikasi).")
    return len(df)

def verify_warehouse_data():
    """
    FUNGSI 3: Memvalidasi Kualitas Data & Membedakan Data yang Terverifikasi.
    Data yang lolos verifikasi diubah statusnya menjadi VERIFIED dan disimpan ke folder data/verified/.
    """
    print("=" * 65)
    print(">>> [STEP 3 / FUNGSI 3] VERIFIKASI DATA (MENGUBAH KE STATUS VERIFIED) <<<")
    print("=" * 65)
    
    _, _, loaded_dir, verified_dir, processed_dir = get_base_dirs()
    sqlite_main = os.path.join(processed_dir, "air_quality_warehouse.db")
    main_engine = sqlalchemy.create_engine(f"sqlite:///{sqlite_main}")

    # 1. Baca data yang berstatus LOADED_UNVERIFIED
    df_loaded = pd.read_sql("SELECT * FROM air_quality_daily", con=main_engine)
    summary_loaded = pd.read_sql("SELECT * FROM air_quality_province_summary", con=main_engine)

    total_records = len(df_loaded)
    if total_records == 0:
        raise ValueError("[ERROR] Verifikasi Gagal: Tidak ada data load yang ditemukan untuk diverifikasi.")

    # 2. Uji Integritas Data (Quality Check Rules)
    print("[1/3] Memeriksa kelengkapan nilai kolom kritis (Missing Values Check)...")
    critical_cols = ["city", "province", "date", "us_aqi_mean", "pm2_5_mean"]
    for col in critical_cols:
        null_count = df_loaded[col].isnull().sum()
        if null_count > 0:
            raise ValueError(f"[ERROR] Verifikasi Gagal: Ditemukan {null_count} nilai null pada kolom {col}.")
    print("      -> Lolos: Tidak ada null pada kolom kritis.")

    print("[2/3] Memeriksa rentang logis data (Range & Anomaly Check)...")
    invalid_aqi = df_loaded[df_loaded["us_aqi_mean"] < 0]
    if len(invalid_aqi) > 0:
        raise ValueError(f"[ERROR] Verifikasi Gagal: Ditemukan {len(invalid_aqi)} baris dengan nilai AQI negatif.")
    print("      -> Lolos: Nilai AQI berada dalam rentang valid non-negatif.")

    print("[3/3] Memeriksa konsistensi agregasi provinsi...")
    if len(summary_loaded) == 0:
        raise ValueError("[ERROR] Verifikasi Gagal: Tabel ringkasan provinsi kosong.")
    print(f"      -> Lolos: {len(summary_loaded)} entitas provinsi terverifikasi.")

    # 3. Lolos Verifikasi -> Update Status Menjadi VERIFIED
    verify_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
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
    verified_sqlite_engine = sqlalchemy.create_engine(f"sqlite:///{verified_sqlite_path}")
    df_loaded.to_sql(name="air_quality_daily_verified", con=verified_sqlite_engine, if_exists="replace", index=False, chunksize=5000)
    summary_loaded.to_sql(name="air_quality_province_summary_verified", con=verified_sqlite_engine, if_exists="replace", index=False)

    # 6. Update status di SQLite Utama & PostgreSQL
    df_loaded.to_sql(name="air_quality_daily", con=main_engine, if_exists="replace", index=False, chunksize=5000)
    summary_loaded.to_sql(name="air_quality_province_summary", con=main_engine, if_exists="replace", index=False)

    try:
        db_url = sqlalchemy.engine.URL.create(
            drivername="postgresql+psycopg",
            username="airflow",
            password="airflow",
            host="postgres",
            port=5432,
            database="airflow",
        )
        engine = sqlalchemy.create_engine(db_url)
        df_loaded.to_sql(name="air_quality_daily", con=engine, if_exists="replace", index=False, chunksize=5000)
        summary_loaded.to_sql(name="air_quality_province_summary", con=engine, if_exists="replace", index=False)
        print("[OK] Status data di PostgreSQL Warehouse telah diperbarui menjadi 'VERIFIED'.")
    except Exception as e:
        print(f"[WARN] PostgreSQL sync note: {e}")

    print("=" * 65)
    print(f"[OK] VERIFIKASI SUKSES 100%!")
    print(f"[OK] Status Berubah: 'LOADED_UNVERIFIED' ===> 'VERIFIED'")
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

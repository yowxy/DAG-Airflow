#!/usr/bin/env python3
"""
Skrip Pengecekan Demo Langsung di Depan Dosen:
Membuktikan perbedaan data RAW, LOADED (Unverified), dan VERIFIED.
"""

import os
import sqlite3
import pandas as pd

def check_demo_status():
    print("=" * 72)
    print("   DEMO AIRFLOW KELOMPOK 1: STATUS DATA LOAD VS VERIFIED")
    print("=" * 72)

    # 1. Pengecekan Lokasi File Fisik
    raw_file = os.path.join("data", "raw", "idn_air_quality_daily.csv")
    loaded_file = os.path.join("data", "loaded", "air_quality_daily_loaded_unverified.csv")
    verified_file = os.path.join("data", "verified", "air_quality_daily_verified.csv")

    loaded_db = os.path.join("data", "loaded", "air_quality_staging_loaded.db")
    verified_db = os.path.join("data", "verified", "air_quality_warehouse_verified.db")
    main_db = os.path.join("data", "processed", "air_quality_warehouse.db")

    print("\n[STEP 1] STATUS BERKAS PENYIMPANAN FISIK:")
    print("-" * 72)
    print(f" 1. Data RAW (Masukan)         : {'[ADA]' if os.path.exists(raw_file) else '[BELUM]'} -> {raw_file}")
    print(f" 2. Data LOAD (Unverified)     : {'[ADA]' if os.path.exists(loaded_file) else '[BELUM]'} -> {loaded_file}")
    print(f" 3. Data VERIFIED (Tervalidasi): {'[ADA]' if os.path.exists(verified_file) else '[BELUM]'} -> {verified_file}")
    print(f" 4. Database Staging (Loaded)  : {'[ADA]' if os.path.exists(loaded_db) else '[BELUM]'} -> {loaded_db}")
    print(f" 5. Database Warehouse Verified: {'[ADA]' if os.path.exists(verified_db) else '[BELUM]'} -> {verified_db}")

    # 2. Pengecekan Status Metadata di Database
    target_db = main_db if os.path.exists(main_db) else (verified_db if os.path.exists(verified_db) else loaded_db)

    if os.path.exists(target_db):
        print("\n[STEP 2 & 3] STATUS METADATA VERIFIKASI PADA DATABASE:")
        print("-" * 72)
        conn = sqlite3.connect(target_db)
        try:
            # Hitung jumlah berdasarkan status
            query = "SELECT verification_status, COUNT(*) as total_baris, MIN(loaded_at) as loaded_waktu, MAX(verified_at) as verified_waktu FROM air_quality_daily GROUP BY verification_status"
            df_status = pd.read_sql_query(query, conn)
            print(df_status.to_string(index=False))

            print("\n[SAMPLE DATA] 3 Baris Contoh dengan Kolom Status:")
            query_sample = "SELECT city, province, date, us_aqi_mean, aqi_category, verification_status, loaded_at, verified_at FROM air_quality_daily LIMIT 3"
            df_sample = pd.read_sql_query(query_sample, conn)
            print(df_sample.to_string(index=False))
        except Exception as e:
            print(f"(Tabel belum memiliki kolom status baru: {e})")
        finally:
            conn.close()
    else:
        print("\n[INFO] Database belum dibuat. Jalankan pipeline Airflow terlebih dahulu.")

    print("\n" + "=" * 72)
    print("DEMO CHECK SELESAI: Pembeda Data Raw, Loaded, dan Verified Siap Diuji!")
    print("=" * 72)

if __name__ == "__main__":
    check_demo_status()

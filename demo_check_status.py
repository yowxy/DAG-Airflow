#!/usr/bin/env python3
"""
Skrip Pengecekan Demo Langsung di Depan Dosen:
Membuktikan perbedaan data RAW, LOAD (Unverified / Gagal Verify), dan VERIFIED.
"""

import os
import sqlite3
import pandas as pd


def inspect_sqlite_table(db_path, table_name, label):
    """Membaca ringkasan status dan 3 sampel baris dari tabel SQLite."""
    print(f"\n[{label}] -> {db_path} (tabel: {table_name})")
    print("-" * 72)
    if not os.path.exists(db_path):
        print("[BELUM] File database belum tersedia.")
        return

    conn = sqlite3.connect(db_path)
    try:
        tables = pd.read_sql_query(
            "SELECT name FROM sqlite_master WHERE type='table'", conn
        )["name"].tolist()
        if table_name not in tables:
            print(f"[BELUM] Tabel '{table_name}' belum ada di database.")
            return

        query_status = (
            f"SELECT verification_status, COUNT(*) as total_baris, "
            f"MIN(loaded_at) as loaded_waktu, MAX(verified_at) as verified_waktu "
            f"FROM {table_name} GROUP BY verification_status"
        )
        df_status = pd.read_sql_query(query_status, conn)
        print(df_status.to_string(index=False))

        print("\nSampel 3 Baris:")
        query_sample = (
            f"SELECT city, province, date, us_aqi_mean, aqi_category, "
            f"verification_status, loaded_at, verified_at FROM {table_name} LIMIT 3"
        )
        df_sample = pd.read_sql_query(query_sample, conn)
        print(df_sample.to_string(index=False))
    except Exception as e:
        print(f"(Gagal membaca metadata status: {e})")
    finally:
        conn.close()


def check_demo_status():
    print("=" * 72)
    print("   DEMO AIRFLOW KELOMPOK 1: STATUS DATA RAW vs LOAD vs VERIFIED")
    print("=" * 72)

    raw_file = os.path.join("data", "raw", "idn_air_quality_daily.csv")
    load_file = os.path.join("data", "load", "air_quality_daily_load_unverified.csv")
    failed_file = os.path.join("data", "load", "air_quality_daily_failed_verify.csv")
    failed_report = os.path.join("data", "load", "verification_failed_report.txt")
    verified_file = os.path.join("data", "verified", "air_quality_daily_verified.csv")

    load_db = os.path.join("data", "load", "air_quality_staging_load.db")
    verified_db = os.path.join("data", "verified", "air_quality_warehouse_verified.db")
    main_db = os.path.join("data", "processed", "air_quality_warehouse.db")

    print("\n[RINGKASAN BERKAS PENYIMPANAN FISIK]")
    print("-" * 72)
    print(f" 1. Data RAW (Masukan)             : {'[ADA]' if os.path.exists(raw_file) else '[BELUM]'} -> {raw_file}")
    print(f" 2. Data LOAD (Belum Verify)       : {'[ADA]' if os.path.exists(load_file) else '[BELUM]'} -> {load_file}")
    print(f" 3. Data Gagal Verify (Jika Gagal) : {'[ADA]' if os.path.exists(failed_file) else '[TIDAK ADA]'} -> {failed_file}")
    print(f" 4. Data VERIFIED (Tervalidasi)    : {'[ADA]' if os.path.exists(verified_file) else '[BELUM]'} -> {verified_file}")
    print(f" 5. Database Staging (Load)        : {'[ADA]' if os.path.exists(load_db) else '[BELUM]'} -> {load_db}")
    print(f" 6. Database Warehouse Verified    : {'[ADA]' if os.path.exists(verified_db) else '[BELUM]'} -> {verified_db}")
    print(f" 7. Database Warehouse Utama       : {'[ADA]' if os.path.exists(main_db) else '[BELUM]'} -> {main_db}")

    if os.path.exists(failed_report):
        print("\n[PERINGATAN: TAHAP VERIFIKASI TERAKHIR GAGAL]")
        print("-" * 72)
        with open(failed_report, "r", encoding="utf-8") as f:
            print(f.read().strip())

    if os.path.exists(raw_file):
        raw_df = pd.read_csv(raw_file)
        print(f"\n[STEP 1 - DATA RAW] {len(raw_df):,} baris, {len(raw_df.columns)} kolom (belum ada kolom status/transformasi).")

    inspect_sqlite_table(load_db, "air_quality_daily_load", "STEP 2 - DATA LOAD (UNVERIFIED)")
    inspect_sqlite_table(verified_db, "air_quality_daily_verified", "STEP 3 - DATA VERIFIED (TERVALIDASI)")
    inspect_sqlite_table(main_db, "air_quality_daily", "WAREHOUSE UTAMA (STATUS TERKINI)")

    print("\n" + "=" * 72)
    print("DEMO CHECK SELESAI: Pembeda Data Raw, Load, dan Verified Ditampilkan!")
    print("=" * 72)


if __name__ == "__main__":
    check_demo_status()

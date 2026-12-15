import os
import yaml
import duckdb
import requests
import numpy as np
import pandas as pd
import geopandas as gpd
import pyarrow.parquet as pq
from minio import Minio
from joblib import Parallel, delayed
from tqdm import tqdm


def read_valid_parquets(con, block_parquet_paths, tile_label):
    try:
        return con.sql(f"""
            SELECT *
            FROM read_parquet({block_parquet_paths}, union_by_name=true)
        """).df()
    except duckdb.Error:
        valid_paths = []
        for p in block_parquet_paths:
            try:
                pq.read_metadata(p)
                valid_paths.append(p)
            except Exception as e:
                print(f"[{tile_label}] Corrupted Parquet skipped: {p} ({e})")

        if not valid_paths:
            return pd.DataFrame()

        return con.sql(f"""
            SELECT *
            FROM read_parquet({valid_paths}, union_by_name=true)
        """).df()


s3_ip = '192.168.49.33:8333'
server_name = 'shiva'
gedi_product = 'l2v003.gedi_20190418_20260510_go_epsg.4326_v20261210'
final_gedi_product = 'olm.gedi_l2v003_20190418_20260510_v20261214'
shpfile = '/mnt/slurm/jobs/edtm_modeling/5degree_tile_full.gpkg'
gdf_all = gpd.read_file(shpfile).to_crs('EPSG:4326')
ids = gdf_all.id

# --- Configuration ---
with open("./config.yaml", 'r') as stream:
    config = yaml.safe_load(stream)

s3_config = {
    'access_key': config['ACCESS_KEY'],
    'secret_access_key': config['SECRET_KEY'],
    'host': s3_ip,
    'bucket': 'global'
}

# 1. Collect all arguments from the directory tree
base_dir = f'/mnt/gaia/raw/GEDI/tmp-gedi-ard/level2/{gedi_product}'
args = []

for lon_entry in tqdm(os.scandir(base_dir)):
    if not lon_entry.is_dir():
        continue
    lon = lon_entry.name.split('=')[-1]

    for lat_entry in os.scandir(lon_entry.path):
        if not lat_entry.is_dir():
            continue
        lat = lat_entry.name.split('=')[-1]

        for year_entry in os.scandir(lat_entry.path):
            if not year_entry.is_dir():
                continue
            year = year_entry.name.split('=')[-1]

            block_parquet_paths = [
                i.path for i in os.scandir(year_entry.path)
                if i.is_file() and i.name.endswith('.parquet')
            ]

            if block_parquet_paths:
                args.append((int(lon), int(lat), year, block_parquet_paths))

print(f"Total tasks to process: {len(args)}")


def worker(lon, lat, year, block_parquet_paths):
    X = f"{int(lon + 180):03d}"  # e.g., 5 -> "185", -175 -> "005"
    if lon == 180:
        X = "000s"
    Y = f"{int(lat + 90):03d}"   # e.g., 45 -> "135"
    tile_label = f"{lon}_{lat}_{year}"
    root_partition = f'/mnt/{server_name}/{final_gedi_product}'
    partition_file = f'gedi_level2_v_25m_sg_{year}0101_{year}1231_go01..x{X}y{Y}_epsg4326_v3.0.0_srl08.parquet'
    out_file = f'{root_partition}/{partition_file}'
    s3_path = f'glidar/{final_gedi_product}/{partition_file}'
    s3_url = f"http://192.168.1.30:8333/global/{s3_path}"

    # 1. Check if the file already exists on S3 before opening DuckDB or creating dirs
    try:
        response = requests.head(s3_url, timeout=10)
        if response.status_code == 200:
            print(f'Tile {tile_label}: already on S3, skipping')
            return
    except requests.RequestException as e:
        print(f'Warning: HTTP check failed for {s3_url}: {e}')

    # 2. Read valid Parquets using helper function
    con = duckdb.connect()
    con.execute("SET threads = 1;")
    try:
        gdf_gedi = read_valid_parquets(con, block_parquet_paths, tile_label)
    finally:
        con.close()

    if len(gdf_gedi) == 0:
        print(f'Tile {tile_label}: no point at all')
        return

    gdf_gedi = gpd.GeoDataFrame(
        gdf_gedi,
        geometry=gpd.points_from_xy(gdf_gedi.longitude, gdf_gedi.latitude),
        crs="EPSG:4326"
    )

    os.makedirs(root_partition, exist_ok=True)

    if len(gdf_gedi) > 1000:
        print(f'Tile {tile_label}: Enough points (n>1000) for visualization')
        geojson_dir = f'/mnt/{server_name}/gedi-ard'
        os.makedirs(geojson_dir, exist_ok=True)
        gdf_gedi.sample(1000).to_file(
            f'{geojson_dir}/lon.{lon}_lat.{lat}_year.{year}.geojson',
            driver='GeoJSON'
        )

    gdf_gedi.to_parquet(
        out_file,
        schema_version="2.0.0",
        compression="zstd",
        compression_level=15,
        row_group_size=100_000,
    )

    # 3. Upload to S3 and clean up local file
    client = Minio(
        s3_config['host'],
        access_key=s3_config['access_key'],
        secret_key=s3_config['secret_access_key'],
        secure=False
    )
    client.fput_object(s3_config['bucket'], s3_path, out_file)
    print(f'{s3_url} is on S3')
    os.remove(out_file)


# 3. Execute in parallel (unpacking each tuple with *arg)
Parallel(n_jobs=-5)(delayed(worker)(*arg) for arg in args)
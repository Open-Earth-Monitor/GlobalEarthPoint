import os
os.environ['USE_PYGEOS'] = '0'
import sys
import gc
import math
import h5py
import numpy as np
import pandas as pd
import geopandas as gpd
import pyarrow as pa
import pyarrow.parquet as pq
from joblib import Parallel, delayed
from tqdm import tqdm
start_tile = int(sys.argv[1])
end_tile = int(sys.argv[2])
dataset_name = 'l2v003.gedi_20190418_20260510_go_epsg.4326_v20261210'
dataset_path = f'/mnt/gaia/raw/GEDI/tmp-gedi-ard/level2/{dataset_name}'

os.makedirs(dataset_path, exist_ok=True)

landmask = gpd.read_file('/mnt/slurm/jobs/gedi-l2-fusion/gedi_cover_glad_tile_masked_v2.gpkg')
folder_a = '/mnt/gaia/raw/GEDI/GEDI02_A.003'
folder_b = '/mnt/gaia/raw/GEDI/GEDI02_B.003'
args = []

# Pair GEDI02_A and GEDI02_B files by shared granule key
for sub_dir in tqdm(os.scandir(folder_a)):
    if not sub_dir.is_dir():
        continue

    sub_dir_b = os.path.join(folder_b, sub_dir.name)
    if not os.path.isdir(sub_dir_b):
        continue

    files_a = {}
    for file in os.scandir(sub_dir.path):
        if file.name.endswith('.h5') and file.name.startswith('GEDI02_A_'):
            key = '_'.join(file.name.split('_')[2:6])
            files_a[key] = file.path

    files_b = {}
    for file in os.scandir(sub_dir_b):
        if file.name.endswith('.h5') and file.name.startswith('GEDI02_B_'):
            key = '_'.join(file.name.split('_')[2:6])
            files_b[key] = file.path

    for key, path_a in files_a.items():
        if key in files_b:
            args.append((path_a, files_b[key]))

print(f'paired_file_number: {len(args)}')
args = args[start_tile:end_tile]

# GEDI02_A v003 algorithm setting groups
ALGOS = [1, 2, 5, 10]

# GEDI02_B v003 fields (with rhov_rhog and both rel2 & rel3 quality flags)
L2B_FIELDS = [
    'cover', 'num_detectedmodes', 'omega', 'pai', 'pgap_theta',
    'rg', 'rv', 'rhov_rhog', 'selected_rg_algorithm',
    'selected_l2a_algorithm', 'fhd_normal', 'surface_flag',
    'leaf_off_flag', 'l2b_quality_flag_rel2', 'l2b_quality_flag_rel3'
]


def get_sds(sds_list, beam, name):
    matches = [g for g in sds_list if g.endswith(f'/{name}') and g.startswith(f'{beam}/')]
    return matches[0] if matches else None


def worker(L2A_path, L2B_path):
    try:
        base_template = os.path.basename(L2A_path)[:-3].replace('_A', '') + '{i}.parquet'
        year, month = L2A_path.split('/')[-2].split('.')[0:2]

        # --- 1. Read GEDI02_A ---
        with h5py.File(L2A_path, 'r') as gediL2A:
            gediL2A_objs = []
            gediL2A.visit(gediL2A_objs.append)
            gediSDS_a = [o for o in gediL2A_objs if isinstance(gediL2A[o], h5py.Dataset)]
            beamNames = [g for g in gediL2A.keys() if g.startswith('BEAM')]

            (
                delta_time, shotnumber, beamname, latitude, longitude, elev_lowestmode,
                rh, sensitivity, solar_elevation, quality_flag, degrade_flag
            ) = ([] for _ in range(11))

            rh_algos = {a: [] for a in ALGOS}
            elev_algos = {a: [] for a in ALGOS}
            sens_algos = {a: [] for a in ALGOS}
            valid_beams = []

            for i, b in enumerate(beamNames):
                if get_sds(gediSDS_a, b, 'delta_time') is None or get_sds(gediSDS_a, b, 'rh_a1') is None:
                    continue

                valid_beams.append(b)
                dt = gediL2A[get_sds(gediSDS_a, b, 'delta_time')][()]
                delta_time.extend(dt)
                beamname.extend([i] * len(dt))

                shotnumber.extend(gediL2A[get_sds(gediSDS_a, b, 'shot_number')][()])
                latitude.extend(gediL2A[get_sds(gediSDS_a, b, 'lat_lowestmode')][()])
                longitude.extend(gediL2A[get_sds(gediSDS_a, b, 'lon_lowestmode')][()])
                elev_lowestmode.extend(gediL2A[get_sds(gediSDS_a, b, 'elev_lowestmode')][()])
                rh.extend(gediL2A[get_sds(gediSDS_a, b, 'rh')][()])
                sensitivity.extend(gediL2A[get_sds(gediSDS_a, b, 'sensitivity')][()])
                solar_elevation.extend(gediL2A[get_sds(gediSDS_a, b, 'solar_elevation')][()])
                quality_flag.extend(gediL2A[get_sds(gediSDS_a, b, 'quality_flag')][()])
                degrade_flag.extend(gediL2A[get_sds(gediSDS_a, b, 'degrade_flag')][()])

                for a in ALGOS:
                    rh_algos[a].extend(gediL2A[get_sds(gediSDS_a, b, f'rh_a{a}')][()])
                    elev_algos[a].extend(gediL2A[get_sds(gediSDS_a, b, f'elev_lowestmode_a{a}')][()])
                    sens_algos[a].extend(gediL2A[get_sds(gediSDS_a, b, f'sensitivity_a{a}')][()])

        if not delta_time:
            print(f'no valid beam data in {L2A_path}')
            return

        # --- 2. Filter L2A by quality flags & landmask ---
        arr_l2a = np.array((
            delta_time, beamname, shotnumber, latitude, longitude, elev_lowestmode,
            sensitivity, solar_elevation,
            *(elev_algos[a] for a in ALGOS),
            *(sens_algos[a] for a in ALGOS),
        ))

        mask = (
            (np.array(sensitivity) >= 0.95) &
            (np.array(quality_flag) != 0) &
            (np.array(degrade_flag) <= 0)
        )
        arr_l2a_filtered = arr_l2a[:, mask]
        arr_l2a = None

        df_pts = pd.DataFrame(arr_l2a_filtered[3:5, :].T, columns=['latitude', 'longitude'])
        gdf = gpd.GeoDataFrame(
            df_pts,
            geometry=gpd.points_from_xy(df_pts.longitude, df_pts.latitude),
            crs="EPSG:4326"
        )
        arr_slice = gpd.sjoin(gdf, landmask).index
        gdf = None
        df_pts = None

        arr_l2a_filtered = arr_l2a_filtered[:, arr_slice]

        if arr_l2a_filtered.shape[1] == 0:
            print(f'no valid point in {L2A_path}')
            return

        print(f'{L2A_path} has valid data points')

        # 101-element RH arrays handled separately
        arr_rh = {
            'rh': (np.array(rh)[mask][arr_slice] * 100).astype(np.int16),
            **{f'rh_a{a}': np.array(rh_algos[a])[mask][arr_slice].astype(np.int16) for a in ALGOS}
        }

        # --- 3. Read GEDI02_B (only for the same valid_beams) ---
        with h5py.File(L2B_path, 'r') as gediL2B:
            gediL2B_objs = []
            gediL2B.visit(gediL2B_objs.append)
            gediSDS_b = [o for o in gediL2B_objs if isinstance(gediL2B[o], h5py.Dataset)]

            l2b_data = {field: [] for field in L2B_FIELDS}
            for b in valid_beams:
                for field in L2B_FIELDS:
                    sds_path = get_sds(gediSDS_b, b, field)
                    l2b_data[field].extend(gediL2B[sds_path][()])

        arr_l2b = np.array([l2b_data[field] for field in L2B_FIELDS])
        l2b_data = None
        arr_l2b_filtered = arr_l2b[:, mask][:, arr_slice]
        arr_l2b = None

        # --- 4. Scale, combine, and write Parquet ---
        l2a_dot = np.array(
            [1, 1, 1, 1, 1, 100, 10000, 1] +  # elev_lowestmode, sensitivity
            [100] * len(ALGOS) +              # elev_lowestmode_a*
            [10000] * len(ALGOS)              # sensitivity_a*
        )
        # 15 values matching L2B_FIELDS (rhov_rhog scaled by 10000)
        l2b_dot = np.array([10000, 1, 10000, 1000, 10000, 10, 10, 10000, 1, 1, 100, 1, 1, 1, 1])

        arr_l2 = np.hstack((arr_l2a_filtered.T * l2a_dot, arr_l2b_filtered.T * l2b_dot))
        arr_l2a_filtered = None
        arr_l2b_filtered = None
        arr_l2[~np.isfinite(arr_l2)] = -2147483648

        columns = (
            ['delta_time', 'beamname', 'shotnumber', 'latitude', 'longitude',
             'elev_lowestmode', 'sensitivity', 'solar_elevation'] +
            [f'elev_lowestmode_a{a}' for a in ALGOS] +
            [f'sensitivity_a{a}' for a in ALGOS] +
            L2B_FIELDS
        )

        df = pd.DataFrame(arr_l2, columns=columns)
        arr_l2 = None

        df['night_flag'] = df['solar_elevation'] < 0
        df['surface_flag'] = df['surface_flag'] == 1
        df['leaf_off_flag'] = df['leaf_off_flag'] == 1
        df['l2b_quality_flag_rel2'] = df['l2b_quality_flag_rel2'] == 1
        df['l2b_quality_flag_rel3'] = df['l2b_quality_flag_rel3'] == 1

        df['year'] = int(year)
        df['lat'] = df['latitude'].apply(lambda x: math.floor(x / 5) * 5)
        df['lon'] = df['longitude'].apply(lambda x: math.floor(x / 5) * 5)

        pd_dtype = {
            'delta_time': np.int64,
            'beamname': np.uint8,
            'shotnumber': np.int64,
            'latitude': np.float64,
            'longitude': np.float64,
            'elev_lowestmode': np.int32,
            'sensitivity': np.int16,
            'night_flag': bool,
            **{f'elev_lowestmode_a{a}': np.int32 for a in ALGOS},
            **{f'sensitivity_a{a}': np.int16 for a in ALGOS},
            'cover': np.int16,
            'num_detectedmodes': np.uint8,
            'omega': np.int16,
            'pai': np.int16,
            'pgap_theta': np.int16,
            'rg': np.int32,
            'rv': np.int32,
            'rhov_rhog': np.int32,
            'selected_rg_algorithm': np.uint8,
            'selected_l2a_algorithm': np.uint8,
            'fhd_normal': np.int16,
            'surface_flag': bool,
            'leaf_off_flag': bool,
            'l2b_quality_flag_rel2': bool,
            'l2b_quality_flag_rel3': bool,
            'lon': np.int16,
            'lat': np.int16,
            'year': np.uint16
        }

        data = df[list(pd_dtype.keys())].astype(pd_dtype)
        df = None

        for col_name, values in arr_rh.items():
            data[col_name] = [[i] for i in values]

        print(f'L2 {base_template} writes to parquet dataset')
        pq.write_to_dataset(
            pa.Table.from_pandas(data),
            dataset_path,
            partition_cols=['lon', 'lat', 'year'],
            existing_data_behavior='overwrite_or_ignore',
            basename_template=base_template,
            compression="snappy",
            version="2.4"
        )

    except Exception as e:
        print(f'ERROR in {L2A_path} / {L2B_path}: {e}')
        return
    finally:
        gc.collect()


Parallel(n_jobs=-5)(delayed(worker)(a, b) for a, b in args)
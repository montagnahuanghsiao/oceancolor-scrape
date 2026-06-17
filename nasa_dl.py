import os
import requests
import logging
import argparse
import time
import xarray as xr
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timedelta

# ---------------------------------------------------------------------------
# 1. Log 設定
# ---------------------------------------------------------------------------
LOG_DIR = "/opt/zfs/project/logs"
os.makedirs(LOG_DIR, exist_ok=True)

today_str = datetime.now().strftime("%Y-%m-%d")
LOG_PATH = os.path.join(LOG_DIR, f"nasa_dl_{today_str}.log")

logging.basicConfig(
    filename=LOG_PATH,
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filemode="a",
)

# ---------------------------------------------------------------------------
# 2. 資料對照表
# ---------------------------------------------------------------------------
DATA_KEYWORDS = {
    "CHL": "CHL.chlor_a.4km",
    "NFLH": "FLH.nflh.4km",
    "SST": "SST.sst.4km",
    "SST4": "SST4.sst4.4km",
    "NSST": "NSST.sst.4km",
    "POC": "POC.poc.4km"
}

DATA_VARS = {
    "CHL": "chlor_a",
    "NFLH": "nflh",
    "SST": "sst",
    "SST4": "sst4",
    "NSST": "sst",
    "POC": "poc",
}

NC_MIN_SIZE = 100 * 1024  # 100 KB


# ---------------------------------------------------------------------------
# 3. 下載（429 retry + HTML 偵測）
#    Fix: retry 等待時間改為指數退避，最長單次 5 分鐘，總計可撐 ~15 分鐘限速
# ---------------------------------------------------------------------------
def attempt_download(filename, full_path, cookie):
    """
    下載單一檔案。
    - 429：指數退避 retry，最多 6 次（10s / 30s / 60s / 120s / 300s / 300s）
    - HTML response：視為 Cookie 失效，直接回 401
    """
    url = f"https://oceandata.sci.gsfc.nasa.gov/getfile/{filename}"
    wait_sched = [10, 30, 60, 120, 300, 300]  # 每次 429 的等待秒數

    for retry in range(len(wait_sched) + 1):
        try:
            resp = requests.get(
                url,
                headers={"Cookie": cookie},
                timeout=60,
            )

            if resp.status_code == 429:
                if retry >= len(wait_sched):
                    logging.error(f"🚨 超過重試上限仍遭限速，放棄: {filename}")
                    return False, 429
                wait_sec = wait_sched[retry]
                logging.warning(
                    f"🚨 HTTP 429 限速 (第 {retry+1}/{len(wait_sched)} 次重試)，"
                    f"等待 {wait_sec} 秒"
                )
                time.sleep(wait_sec)
                continue

            if resp.status_code != 200:
                return False, resp.status_code

            # Cookie 過期時 NASA 回 HTTP 200 + HTML 登入頁
            content_type = resp.headers.get("Content-Type", "").lower()
            if "html" in content_type:
                logging.error(f"⚠️ NASA 回傳 HTML (Cookie 可能失效): {filename}")
                return False, 401

            with open(full_path, "wb") as f:
                f.write(resp.content)
            return True, 200

        except Exception as e:
            logging.error(f"⚠️ 網路錯誤 {filename}: {e}")
            time.sleep(5)

    return False, 500


# ---------------------------------------------------------------------------
# 4. 安全刪除
# ---------------------------------------------------------------------------
def safe_remove(path):
    try:
        if os.path.exists(path):
            os.remove(path)
    except OSError as e:
        logging.warning(f"⚠️ 無法刪除檔案 {path}: {e}")


# ---------------------------------------------------------------------------
# 5. 一般轉檔（CHL / KD490 / NFLH）
# ---------------------------------------------------------------------------
def process_to_parquet(nc_path, parquet_path, data_type, date_str):
    """
    小資料集用。
    xarray 先在陣列層級 drop NaN，再轉 DataFrame，減少記憶體用量。
    """
    parquet_written = False
    try:
        logging.info(f"開始轉檔: {os.path.basename(nc_path)}")

        var_name = DATA_VARS[data_type]

        with xr.open_dataset(
            nc_path,
            mask_and_scale=True,  # 套用 scale_factor / add_offset
            decode_cf=True,
        ) as ds:
            ds = ds[[var_name]]
            ds = ds.where(ds[var_name].notnull(), drop=True)
            df = ds.to_dataframe().reset_index()

        df["date"] = pd.to_datetime(date_str, format="%Y%m%d")

        required_cols = ["date", "lat", "lon", var_name]
        if all(c in df.columns for c in ["lat", "lon"]):
            df = df[required_cols]

        df = df.dropna(subset=[var_name])

        df.to_parquet(parquet_path, index=False, compression="snappy")

        if os.path.exists(parquet_path) and os.path.getsize(parquet_path) > 1024:
            parquet_written = True

        logging.info(f"轉檔完成: {os.path.basename(parquet_path)}")

    except Exception as e:
        logging.error(f"⚠️ 轉檔失敗 {nc_path}: {e}")
        safe_remove(parquet_path)  # 避免留下損壞的 parquet

    finally:
        safe_remove(nc_path)

    return parquet_written


# ---------------------------------------------------------------------------
# 6. Streaming 轉檔（SST / SST4）
#    Fix 清單：
#    (a) 改用 numpy raw array 操作，完全繞過 xarray → pandas 的展開
#    (b) ParquetWriter 移入 try/finally，保證 close
#    (c) 部分成功偵測：crash 後清除損壞 parquet
#    (d) decode_cf=False + mask_and_scale=True 避免 CF metadata 建索引吃 RAM
# ---------------------------------------------------------------------------
def process_to_parquet_streaming(nc_path, parquet_path, data_type, date_str):
    """
    SST / SST4 專用 streaming pipeline。

    核心策略：
      - decode_cf=False 避免 xarray 建 full coordinate index
      - 逐 lat chunk 用 numpy 直接切片，不呼叫 to_dataframe()
      - 每塊立刻轉 pyarrow table 寫 parquet，然後 del 釋放記憶體
      - ParquetWriter 在 finally 保證 close
      - 任何例外都清除殘破 parquet

    記憶體特性：
      chunk_size=200 lat × 8640 lon ≈ 172 萬點，float32 = ~6.6 MB/chunk
      實測峰值約 100~400 MB（視 lon 遮罩密度）
    """
    parquet_written = False
    writer = None
    CHUNK = 200  # lat 方向每次處理的列數

    date_val = pd.to_datetime(date_str, format="%Y%m%d")
    var_name = DATA_VARS[data_type]

    try:
        logging.info(f"開始 streaming 轉檔: {os.path.basename(nc_path)}")

        # decode_cf=False：跳過 CF metadata 解析，避免建全域座標索引
        # mask_and_scale=True：仍然套用 scale_factor / add_offset / _FillValue
        with xr.open_dataset(
            nc_path,
            decode_cf=False,
            mask_and_scale=True,
        ) as ds:
            raw = ds[var_name]  # DataArray，shape (lat, lon)
            lats = ds["lat"].values.astype("float32")
            lons = ds["lon"].values.astype("float32")
            lat_n = raw.sizes["lat"]

            # PyArrow schema（固定，只建一次）
            schema = pa.schema(
                [
                    pa.field("date", pa.date32()),
                    pa.field("lat", pa.float32()),
                    pa.field("lon", pa.float32()),
                    pa.field(var_name, pa.float32()),
                ]
            )

            writer = pq.ParquetWriter(parquet_path, schema, compression="snappy")

            for i in range(0, lat_n, CHUNK):
                # ── numpy 切片（不展開整張 DataArray）──────────────────────
                # ── 修改後 (安全：真正做到硬碟層級的分塊讀取) ──
                chunk_vals = raw.isel(
                    lat=slice(i, i + CHUNK)
                ).values  # shape (k, lon_n)
                chunk_lats = lats[i : i + CHUNK]  # shape (k,)

                # 找有效點（非 NaN）
                valid_mask = ~np.isnan(chunk_vals)
                if not valid_mask.any():
                    del chunk_vals, chunk_lats, valid_mask
                    continue

                # 展開成一維（只取有效點）
                lat_idx, lon_idx = np.where(valid_mask)

                flat_lats = chunk_lats[lat_idx].astype("float32")
                flat_lons = lons[lon_idx].astype("float32")
                flat_vals = chunk_vals[valid_mask].astype("float32")
                n = flat_vals.shape[0]

                # 直接組 pyarrow table，完全不走 pandas
                table = pa.table(
                    {
                        "date": pa.array([date_val.date()] * n, type=pa.date32()),
                        "lat": pa.array(flat_lats, type=pa.float32()),
                        "lon": pa.array(flat_lons, type=pa.float32()),
                        var_name: pa.array(flat_vals, type=pa.float32()),
                    }
                )

                writer.write_table(table)

                # 立即釋放
                del chunk_vals, chunk_lats, valid_mask
                del lat_idx, lon_idx
                del flat_lats, flat_lons, flat_vals, table

        # writer 正常結束
        writer.close()
        writer = None

        if os.path.exists(parquet_path) and os.path.getsize(parquet_path) > 1024:
            parquet_written = True
            logging.info(f"streaming 轉檔完成: {os.path.basename(parquet_path)}")
        else:
            logging.error(f"⚠️ streaming 轉檔後 parquet 為空或不存在: {parquet_path}")

    except Exception as e:
        logging.error(f"⚠️ streaming 轉檔失敗 {nc_path}: {e}")
        # 清除損壞的 parquet（部分成功也清掉，避免誤判）
        safe_remove(parquet_path)

    finally:
        # 保證 writer 一定被 close（即使 exception 在 loop 中間發生）
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        safe_remove(nc_path)

    return parquet_written


# ---------------------------------------------------------------------------
# 7. 主流程
# ---------------------------------------------------------------------------
def download_data(start_str, end_str, data_type):
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    logging.info(f"{now} Start [{data_type}] {start_str} ~ {end_str}")

    script_start_time = time.time()
    total_downloaded = 0
    total_processed = 0
    total_skipped = 0
    small_files = []
    missing_dates = []

    start_date = datetime.strptime(start_str, "%Y-%m-%d")
    end_date = datetime.strptime(end_str, "%Y-%m-%d")

    nasa_cookie = os.getenv("NASA_COOKIE")
    if not nasa_cookie:
        logging.error("致命錯誤：找不到 NASA_COOKIE 環境變數。")
        return

    current = start_date
    while current <= end_date:
        year_str = current.strftime("%Y")
        save_dir = f"/opt/zfs/project/data/{data_type}/{year_str}"
        os.makedirs(save_dir, exist_ok=True)

        date_str = current.strftime("%Y%m%d")
        base_name = f"AQUA_MODIS.{date_str}.L3m.DAY.{DATA_KEYWORDS[data_type]}"
        sci_filename = f"{base_name}.nc"
        nrt_filename = f"{base_name}.NRT.nc"
        parquet_filename = f"{base_name}.parquet"
        sci_path = os.path.join(save_dir, sci_filename)
        nrt_path = os.path.join(save_dir, nrt_filename)
        parquet_path = os.path.join(save_dir, parquet_filename)

        # 冪等檢查
        if os.path.exists(parquet_path) and os.path.getsize(parquet_path) > 1024:
            logging.info(f"⏭️ 已存在 Parquet，跳過: {parquet_filename}")
            total_skipped += 1
            current += timedelta(days=1)
            continue

        day_success = False
        downloaded_nc_path = None

        # 下載：正式版 → NRT 備援
        success, status = attempt_download(sci_filename, sci_path, nasa_cookie)
        if success:
            logging.info(f"✅ 下載完成 (正式版): {sci_filename}")
            downloaded_nc_path = sci_path
        else:
            if status == 404:
                nrt_success, nrt_status = attempt_download(
                    nrt_filename, nrt_path, nasa_cookie
                )
                if nrt_success:
                    logging.info(f"✅ 下載完成 (NRT版): {nrt_filename}")
                    downloaded_nc_path = nrt_path
                else:
                    logging.warning(
                        f"❌ 雙版本皆無數據: {base_name} (HTTP {nrt_status})"
                    )
            elif status == 401:
                logging.error("🚨 Cookie 失效，請更新 NASA_COOKIE 環境變數。")
            elif status == 429:
                logging.warning(f"🚨 超過重試上限仍遭限速: {sci_filename}")
            else:
                logging.warning(f"❌ 下載失敗 (HTTP {status}): {sci_filename}")

        # 大小檢查 → 轉檔
        if downloaded_nc_path is not None:
            nc_size = os.path.getsize(downloaded_nc_path)

            if nc_size < NC_MIN_SIZE:
                size_kb = nc_size / 1024
                logging.warning(
                    f"⚠️ 檔案過小 ({size_kb:.2f} KB < 100 KB)，略過轉檔: "
                    f"{os.path.basename(downloaded_nc_path)}"
                )
                small_files.append(
                    f"{os.path.basename(downloaded_nc_path)} ({size_kb:.2f} KB)"
                )
                safe_remove(downloaded_nc_path)

            else:
                total_downloaded += 1

                if data_type in ("SST", "SST4"):
                    ok = process_to_parquet_streaming(
                        downloaded_nc_path, parquet_path, data_type, date_str
                    )
                else:
                    ok = process_to_parquet(
                        downloaded_nc_path, parquet_path, data_type, date_str
                    )

                if ok:
                    logging.info(f"📦 轉檔成功: {parquet_filename}")
                    total_processed += 1
                    day_success = True

        if not day_success:
            missing_dates.append(date_str)

        current += timedelta(days=1)

    # 結算
    total_elapsed = time.time() - script_start_time
    total_missing = len(missing_dates)
    total_small = len(small_files)

    logging.info("==================================================")
    logging.info(f"📊 任務完成統計 [{data_type}] ({start_str} 至 {end_str})")
    logging.info(
        f"⏱️ 總爬蟲與轉檔時間: {total_elapsed:.2f} 秒 "
        f"(約 {total_elapsed / 60:.2f} 分鐘)"
    )
    logging.info(f"⬇️ 成功下載數 (≥100 KB): {total_downloaded} 個 .nc")
    logging.info(f"📦 成功處理數: {total_processed} 個 .parquet")
    logging.info(f"⏭️ 跳過檔案數: {total_skipped} 個")
    logging.info(f"🔸 過小檔案數 (<100 KB): {total_small} 個")
    logging.info(f"❌ 遺漏檔案數: {total_missing} 個")

    if total_small > 0:
        logging.info(f"🔸 過小檔案清單: {', '.join(small_files)}")
    if total_missing > 0:
        logging.info(f"📅 遺漏日期清單: {', '.join(missing_dates)}")
    logging.info("==================================================")

    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    logging.info(f"{now} End [{data_type}] {start_str} ~ {end_str}")


# ---------------------------------------------------------------------------
# 8. Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True, help="格式: YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="格式: YYYY-MM-DD")
    parser.add_argument(
        "--type",
        required=True,
        choices=list(DATA_KEYWORDS.keys()),
        help="資料類型",
    )
    args = parser.parse_args()
    download_data(args.start, args.end, args.type)

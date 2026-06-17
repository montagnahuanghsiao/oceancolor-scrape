# 路徑清單
$ cd /opt/zfs/tkdt/project/images/py-etl/Dockerfile  # Dockerfile
$ cd /opt/zfs/tkdt/project/yaml/dtadm-nasa-job.yaml  # pod workload
$ cd /opt/zfs/tkdt/project/yaml/dtadm-nasa-auth.yaml # cookie
$ cd /opt/zfs/tkdt/project/bin                       # python 腳本
$ cd /opt/zfs/tkdt/project/data                      # raw data
$ cd /opt/zfs/tkdt/project/logs                      # logging


#===================#
# Dockerfile(tkadm) #
#===================#
# 1. 指定 Python 3.12 官方輕量版映像檔作為基底
FROM python:3.12-slim

# 2. 設定工作目錄 (約定俗成)
WORKDIR /app

# 3. 安裝編譯 netCDF4 所需的 Linux 系統底層依賴庫 (輕量 slim 版必須補上這個，不然 pip 會編譯失敗)
RUN apt-get update && apt-get install -y --no-install-recommends \
    libnetcdf-dev \
    gcc \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# 4. 升級 pip 並安裝大數據清洗與轉檔套件
# 補上了 pandas、xarray、netCDF4，用來處理 .nc 轉 .parquet 任務
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir requests tqdm pandas xarray netCDF4 pyarrow

# 5. 設定預設指令
CMD ["python3"]

#=================#
# 打包上傳(tkadm) #
#=================#

# 1. 建立映像檔 (確保專案路徑正確，標籤命名為 py-etl:3.12)
sudo podman build --format=docker --no-cache --force-rm --squash -t py-etl:3.12 /opt/zfs/project/images/py-etl

# 2. 驗證本機映像檔是否存在
sudo podman images

# 3. 打上私有倉庫的標籤 (對準金庫 dkreg.taroko:5000)
sudo podman tag py-etl:3.12 dkreg.taroko:5000/py-etl:3.12

# 4. 上傳到私有金庫 (傳遞憑證並關閉 TLS 驗證)
sudo podman push --creds bigred:bigred --tls-verify=false dkreg.taroko:5000/py-etl:3.12

# 5. 遠端驗證金庫裡的映像檔清單
dkimg
#====================#
# 目錄就位 .py .yaml #
#====================#
#================================#
# 清空舊pod  kd jobs --all -n dt #
#================================#
#======================#
# 部屬pod  ka -f .yaml #
#======================#
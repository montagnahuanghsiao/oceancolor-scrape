#============#
# Dockerfile #
#============#
FROM python:3.12-slim

WORKDIR /app

# 將 apt-get 更新與套件安裝合併在同一層，並清除緩存以減小體積
RUN apt-get update && apt-get install -y --no-install-recommends \
    libnetcdf-dev \
    gcc \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# 安裝 Python 套件
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir requests tqdm pandas xarray netCDF4 pyarrow

CMD ["python3"]
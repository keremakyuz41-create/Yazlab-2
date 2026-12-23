FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app:/app/sim MPLBACKEND=Agg
# SUMO ikili dosyalarının ihtiyaç duyabileceği sistem kütüphaneleri
RUN apt-get update && apt-get install -y --no-install-recommends \
        libgomp1 libxext6 libxrender1 libxft2 libfontconfig1 libgl1 libglu1-mesa \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY sim/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY common /app/common
COPY sim /app/sim
WORKDIR /app/sim
ENTRYPOINT ["python", "main.py"]
CMD ["demo"]

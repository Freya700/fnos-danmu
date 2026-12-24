FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY danmu_service.py config.json ./
RUN mkdir -p /config

ENV TZ=Asia/Shanghai
ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "-u", "danmu_service.py"]
CMD ["--daemon", "--interval", "21600", "--web", "0.0.0.0:8099"]

# One image for the web application, the Spark master and the Spark workers.
# Debian bookworm is pinned because it is the release that packages Java 17.
FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl ca-certificates procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

# S3 connector matching the Hadoop 3.3.4 client bundled with PySpark 3.5.7.
RUN JARS="$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')/jars" \
 && M=https://repo1.maven.org/maven2 \
 && curl -fsSL -o "$JARS/hadoop-aws-3.3.4.jar" "$M/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" \
 && curl -fsSL -o "$JARS/aws-java-sdk-bundle-1.12.262.jar" "$M/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"

COPY . .

ENV PYTHONPATH=/app \
    APP_HOST=0.0.0.0 \
    APP_PORT=8000

EXPOSE 8000
CMD ["python", "-m", "flask", "--app", "cloudspark.app", "run", "--host", "0.0.0.0", "--port", "8000"]

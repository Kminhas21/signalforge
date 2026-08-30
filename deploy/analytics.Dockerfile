FROM apache/spark:3.5.3-python3

USER root
ENV PYTHONPATH=/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark/python \
    PYARROW_IGNORE_TIMEZONE=1 \
    PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4 pyspark-shell"
RUN pip install --no-cache-dir \
      black==24.8.0 \
	  opentelemetry-api==1.27.0 \
	  opentelemetry-sdk==1.27.0 \
      kafka-python==2.0.2 \
      mypy==1.11.2 \
      pandas==2.0.3 \
      "psycopg[binary]==3.2.2" \
      pyarrow==17.0.0 \
      pytest==8.3.3 \
      ruff==0.6.5 \
      SQLAlchemy==2.0.32 \
      "testcontainers[kafka,postgres]==3.7.1"

WORKDIR /opt/signalforge
COPY analytics ./analytics
COPY pyproject.toml ./pyproject.toml
RUN mkdir -p /checkpoints /home/spark/.ivy2 && chown -R spark:spark /checkpoints /home/spark/.ivy2

USER spark
ENTRYPOINT ["python3", "-m", "analytics.job"]

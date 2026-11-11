FROM apache/superset:4.1.1

USER root
RUN pip install --no-cache-dir \
      "pyhive[hive_pure_sasl]==0.7.0" \
      "thrift==0.20.0" \
      "thrift-sasl==0.4.3" \
      "pure-sasl==0.6.2"
COPY superset_config.py /app/superset_config.py
USER superset

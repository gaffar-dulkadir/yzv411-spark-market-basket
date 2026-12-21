# Spark image with the Python packages the driver code needs.
# The stock apache/spark image ships without pandas, but 02_fpgrowth.py and
# 03_als.py call DataFrame.toPandas() (review finding Ö6).
FROM apache/spark:3.5.5-python3

USER root
RUN pip install --no-cache-dir "pandas>=2.0,<2.3" "numpy>=1.24,<2.0"
USER spark

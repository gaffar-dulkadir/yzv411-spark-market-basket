# Spark image with the Python packages the driver code needs.
# The stock apache/spark image ships without pandas and pyarrow, but the steps
# call DataFrame.toPandas() (with Arrow enabled) and 08 runs pandas directly.
FROM apache/spark:3.5.5-python3

USER root
RUN pip install --no-cache-dir "pandas>=2.0,<2.3" "numpy>=1.24,<2.0" "pyarrow>=12,<18"

# Smoke test: fail the build now, not in the middle of a run (same idea as the Recitation 3 image).
# PySpark is not pip-installed here: it lives in $SPARK_HOME/python.
RUN PYTHONPATH="/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip)" python3 -c "\
import pandas, numpy, pyarrow, pyspark; \
from pyspark.ml.recommendation import ALS; from pyspark.ml.fpm import FPGrowth; \
[print(f'{m.__name__:8s} {m.__version__}') for m in (pandas, numpy, pyarrow, pyspark)]"

USER spark

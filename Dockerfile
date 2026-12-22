FROM nedbank-de-challenge/base:1.0

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Fix PySpark path inside Docker
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# Prepare Snappy native library in an executable image directory.
# This avoids extracting the native library into the runtime /tmp mount.
RUN python -c "import zipfile,pathlib; j=pathlib.Path('/usr/local/lib/python3.11/site-packages/pyspark/jars/snappy-java-1.1.10.3.jar'); d=pathlib.Path('/usr/local/lib/snappy'); d.mkdir(parents=True,exist_ok=True); z=zipfile.ZipFile(j); p='org/xerial/snappy/native/Linux/x86_64/libsnappyjava.so'; f=d/'libsnappyjava.so'; f.write_bytes(z.read(p)); f.chmod(0o755)"

# Required when Docker runs with --network=none
ENV SPARK_LOCAL_IP=127.0.0.1
ENV SPARK_LOCAL_HOSTNAME=localhost
ENV SPARK_LOCAL_DIRS=/data/output/_spark-local
ENV PYSPARK_SUBMIT_ARGS="--conf spark.driver.host=127.0.0.1 --conf spark.driver.bindAddress=127.0.0.1 pyspark-shell"

# Load Snappy directly from the prepared native library.
ENV JAVA_TOOL_OPTIONS="-Djava.net.preferIPv4Stack=true -Dorg.xerial.snappy.lib.path=/usr/local/lib/snappy"

# Preload Delta jars during Docker build while network is available.
# This prevents Delta from trying to download dependencies at runtime.
RUN python -c "from delta import configure_spark_with_delta_pip; from pyspark.sql import SparkSession; b=SparkSession.builder.appName('delta-preload').master('local[1]').config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension').config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog').config('spark.driver.host','127.0.0.1').config('spark.driver.bindAddress','127.0.0.1').config('spark.local.hostname','localhost').config('spark.ui.enabled','false'); s=configure_spark_with_delta_pip(b).getOrCreate(); s.stop()"

COPY pipeline/ pipeline/
COPY config/ config/

CMD ["python", "-m", "pipeline.run_all"]

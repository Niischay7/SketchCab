"""Spark set-up shared by the streaming stages (stage1.py and stage2.py still carry their own copy of ensure_java)."""
import os
import subprocess
import sys


def ensure_java():
    """Spark needs JDK 17+; find one and set JAVA_HOME (there is no `java` on PATH on this Mac)."""
    def major(home):
        out = subprocess.run([f"{home}/bin/java", "-version"], capture_output=True, text=True).stderr
        try:
            return int(out.split('version "')[1].split(".")[0].split('"')[0])
        except (IndexError, ValueError):
            return 0

    try:
        found = subprocess.run(["/usr/libexec/java_home", "-v", "17"], capture_output=True, text=True).stdout.strip()
    except OSError:
        found = ""
    for home in (os.environ.get("JAVA_HOME"), "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
                 found, "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home"):
        if home and os.access(f"{home}/bin/java", os.X_OK) and major(home) >= 17:
            os.environ["JAVA_HOME"] = home
            return
    sys.exit("ERROR: no JDK 17+ found. Install one with: brew install openjdk@17")


def build_spark(app_name, consumers):
    """A local[consumers] SparkSession with the Kafka connector, UTC time zone and ANSI mode off."""
    ensure_java()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    import pyspark
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master(f"local[{consumers}]").appName(app_name)
             .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .config("spark.ui.enabled", "false")
             .config("spark.driver.bindAddress", "127.0.0.1").config("spark.driver.host", "127.0.0.1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false")           # bad timestamps give null instead of an error
             .config("spark.sql.shuffle.partitions", str(consumers))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark

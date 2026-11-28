"""Central configuration: paths, study period, spatial grid and Spark session factory."""
import os

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DATA = os.path.abspath(os.environ.get("UARA_DATA", os.path.join(ROOT, "data")))
RAW = os.path.join(DATA, "raw")                  # landing zone (stands in for HDFS /data/urban/raw)
LAKE = os.path.join(DATA, "lake")                # parquet data lake: bronze / silver / gold
WAREHOUSE = os.path.join(DATA, "warehouse")      # Hive warehouse (managed tables)
METASTORE = os.path.join(DATA, "metastore_db")   # embedded Derby Hive metastore
RESULTS = os.path.abspath(os.environ.get("UARA_RESULTS", os.path.join(ROOT, "results")))
FIGURES = os.path.join(ROOT, "docs", "figures")
MODELS = os.path.join(RESULTS, "models")

# ---------------------------------------------------------------- study period
DOWNLOAD_START = "2018-01-01"      # 2018 is downloaded as lag warm-up only
STUDY_START = "2019-01-01"
STUDY_END = "2025-12-31"
TRAIN_END = "2023-12-31"           # train 2019-2023
VAL_END = "2024-12-31"             # validation 2024, test 2025

# ---------------------------------------------------------------- spatial
# City of Chicago bounding box (used to drop mis-geocoded points such as 0,0)
LAT_MIN, LAT_MAX = 41.64, 42.03
LNG_MIN, LNG_MAX = -87.95, -87.52
CITY_LAT, CITY_LNG = 41.8781, -87.6298   # weather point (Loop)
# ~1 km grid: 0.009 deg latitude ~ 1.00 km, 0.012 deg longitude ~ 0.99 km at 41.9 N
CELL_DLAT, CELL_DLNG = 0.009, 0.012


def cell_of(lat, lng):
    """Pure-python grid index (row, col) for a point; mirrors the Spark expression in clean_fuse."""
    return int((lat - LAT_MIN) // CELL_DLAT), int((lng - LNG_MIN) // CELL_DLNG)


def cell_center(row, col):
    return LAT_MIN + (row + 0.5) * CELL_DLAT, LNG_MIN + (col + 0.5) * CELL_DLNG


def spark_session(app, cores=None, memory=None, hive=True, extra=None):
    """Local-mode Spark session with an embedded Hive metastore (Derby) and a local warehouse dir."""
    from pyspark.sql import SparkSession
    cores = cores or os.environ.get("UARA_CORES", "4")
    memory = memory or os.environ.get("UARA_DRIVER_MEM", "6g")
    b = (SparkSession.builder.appName(app).master(f"local[{cores}]")
         .config("spark.driver.memory", memory)
         .config("spark.sql.shuffle.partitions", os.environ.get("UARA_SHUFFLE", "16"))
         .config("spark.sql.session.timeZone", "America/Chicago")
         .config("spark.sql.warehouse.dir", WAREHOUSE)
         .config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={DATA}")
         .config("javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={METASTORE};create=true"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    if hive:
        b = b.enableHiveSupport()
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark

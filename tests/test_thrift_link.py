"""Verify that PyHive can query a Spark global temporary view."""

import os
import socket
import time

from pyhive import hive
from pyspark.sql import SparkSession
from thrift.transport.TTransport import TTransportException


def test_thrift_server_reads_global_view():
    port = int(os.getenv("THRIFT_TEST_PORT", "10055"))
    host = os.getenv("THRIFT_TEST_HOST", socket.gethostname())
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("thrift-test")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse-test")
        .config("spark.driver.extraJavaOptions", "-Dderby.stream.error.file=/tmp/derby.log")
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            "jdbc:derby:;databaseName=/tmp/metastore_db_test;create=true",
        )
        .config("spark.hadoop.hive.server2.thrift.port", str(port))
        .config("spark.hadoop.hive.server2.thrift.bind.host", "0.0.0.0")
        .config("spark.hadoop.hive.server2.authentication", "NOSASL")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    connection = None
    try:
        spark.createDataFrame(
            [("demo/repo", 5), ("demo/other", 2)],
            "repo STRING, stars INT",
        ).createOrReplaceGlobalTempView("demo_view")
        spark._jvm.org.apache.spark.sql.hive.thriftserver.HiveThriftServer2.startWithContext(
            spark._jsparkSession.sqlContext()
        )

        deadline = time.monotonic() + 60
        last_error = None
        while time.monotonic() < deadline:
            try:
                connection = hive.connect(
                    host=host,
                    port=port,
                    username="test",
                    auth="NOSASL",
                )
                cursor = connection.cursor()
                cursor.execute(
                    "SELECT repo, stars FROM global_temp.demo_view ORDER BY stars DESC"
                )
                rows = cursor.fetchall()
                assert rows == [("demo/repo", 5), ("demo/other", 2)]
                return
            except (OSError, TTransportException) as error:
                last_error = error
                if connection is not None:
                    connection.close()
                    connection = None
                time.sleep(1)
        raise TimeoutError(f"Thrift Server at {host}:{port} did not answer: {last_error}")
    finally:
        if connection is not None:
            connection.close()
        spark.stop()

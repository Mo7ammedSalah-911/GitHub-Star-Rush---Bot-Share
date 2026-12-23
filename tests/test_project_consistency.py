import os
import shutil
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read_env():
    values = {}
    env_path = ROOT / ".env"
    if not env_path.exists():
        env_path = ROOT / ".env.example"
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    return values


def test_versions_topics_ports_layout():
    env = read_env()
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    spark_readme = (ROOT / "spark" / "README.md").read_text(encoding="utf-8")
    requirements = (ROOT / "requirements-test.txt").read_text(encoding="utf-8")
    unit_dockerfile = (ROOT / "tests" / "Dockerfile.unit").read_text(encoding="utf-8")
    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
    assert "spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" in compose
    assert env["SPARK_VERSION"] == "4.1.3"
    assert env["SCALA_VERSION"] == "2.13"
    assert "Spark 4.1.3" in spark_readme
    assert "pyspark==4.1.3" in requirements
    assert "ARG SPARK_VERSION=4.1.3" in unit_dockerfile
    assert ".env" in gitignore.splitlines()
    assert "4.1.3" in readme

    topic_script = (ROOT / "kafka" / "create_topics.sh").read_text(encoding="utf-8")
    assert '--topic "$KEPT_TOPIC"' in topic_script
    assert "--partitions 3" in topic_script
    assert '--topic "$DROPPED_TOPIC"' in topic_script
    assert "--partitions 1" in topic_script
    assert "github-stars (3 partitions)" in readme
    assert "github-dropped (1 partition)" in readme
    assert env["KAFKA_TOPIC"] == "github-stars"
    assert env["KAFKA_DROPPED_TOPIC"] == "github-dropped"

    for host_port, container_port in (
        ("8088", "8088"),
        ("8080", "8080"),
        ("8081", "8080"),
        ("4040", "4040"),
        ("10000", "10000"),
        ("9092", "9092"),
    ):
        assert f":-{host_port}}}:{container_port}" in compose

    expected_paths = [
        "docker-compose.yml", ".env.example", ".gitignore", ".vscode/settings.json",
        "README.md", "README_RUN.md", "start_all.sh", "assets/",
        "nifi/", "nifi/README.md", "nifi/deploy_flow.py",
        "nifi/flow-export/github_star_rush_flow.json",
        "kafka/", "kafka/README.md", "kafka/create_topics.sh",
        "spark/", "spark/app/config.py", "spark/app/transforms.py",
        "spark/app/stream_job.py", "spark/app/log4j2.properties",
        "superset/", "superset/README.md", "superset/Dockerfile",
        "superset/superset_config.py", "superset/entrypoint.sh",
        "superset/create_dashboard.py", "superset/verify_dashboard_data.py",
        "data/", "data/README.md",
        "data/input/", "data/recorded/", "data/nifi_out/", "data/kafka_out/",
        "checkpoints/", "scripts/", "docs/", "tests/",
    ]
    for rel in expected_paths:
        assert (ROOT / rel).exists(), "README layout path missing: " + rel


def test_shell_syntax_and_python_compile():
    bash = shutil.which("bash")
    if bash and os.name != "nt":
        for path in ROOT.rglob("*.sh"):
            if ".git" not in path.parts:
                source = path.read_text(encoding="utf-8").replace("\r\n", "\n")
                result = subprocess.run([bash, "-n"], input=source,
                                        capture_output=True, text=True)
                assert result.returncode == 0, f"bash -n failed: {path}\n{result.stderr}"
    else:
        print("[WARN] bash not found; shell syntax checked by CI on Linux")

    for path in ROOT.rglob("*.py"):
        if any(part in {".venv","venv","__pycache__", ".ivy2"} for part in path.parts):
            continue
        result = subprocess.run(["python", "-m", "py_compile", str(path)], capture_output=True, text=True)
        assert result.returncode == 0, f"py_compile failed: {path}\n{result.stderr}"


def test_running_spark_version_matches_env():
    from pyhive import hive
    from thrift.transport.TTransport import TTransportException

    env = read_env()
    last_error = None
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        try:
            connection = hive.connect(
                host=os.getenv("THRIFT_HOST", "spark"),
                port=int(os.getenv("THRIFT_PORT", "10000")),
                username="test",
                auth="NOSASL",
            )
            try:
                cursor = connection.cursor()
                cursor.execute("SELECT version()")
                version = cursor.fetchone()[0]
                assert env["SPARK_VERSION"] in version, version
                return
            finally:
                connection.close()
        except (TTransportException, OSError) as error:
            last_error = error
            time.sleep(3)
    raise AssertionError(f"Spark Thrift Server was not ready after 300s: {last_error}")

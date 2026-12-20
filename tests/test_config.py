import os
import sys

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark" / "app"))

import config


def test_config_defaults_match_env():
    env = {}
    env_path = ROOT / ".env"
    if not env_path.exists():
        env_path = ROOT / ".env.example"
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            env[key] = value

    assert config.KAFKA_BOOTSTRAP == "kafka:29092"
    assert config.KEPT_TOPIC == env["KAFKA_TOPIC"]
    assert config.DROPPED_TOPIC == env["KAFKA_DROPPED_TOPIC"]
    assert config.STARTING_OFFSETS == env["STARTING_OFFSETS"]
    assert config.STAR_WINDOW_MIN == int(env["STAR_WINDOW_MIN"])
    assert config.STAR_SLIDE_MIN == int(env["STAR_SLIDE_MIN"])
    assert config.BOT_WINDOW_MIN == int(env["BOT_WINDOW_MIN"])
    assert config.MIX_WINDOW_MIN == int(env["MIX_WINDOW_MIN"])
    assert config.WATERMARK_MIN == int(env["WATERMARK_MIN"])
    assert config.TRIGGER_INTERVAL == env["TRIGGER_INTERVAL"]
    assert config.REPORT_INTERVAL_SEC == 20
    assert config.CHECKPOINT_DIR == "/checkpoints"
    assert config.OUTPUT_DIR == "/data/output"
    assert config.THRIFT_PORT == "10000"


def test_environment_variables_override(monkeypatch):
    values = {
        "KAFKA_BOOTSTRAP": "broker.test:9092",
        "KAFKA_TOPIC": "kept.test",
        "KAFKA_DROPPED_TOPIC": "dropped.test",
        "STARTING_OFFSETS": "latest",
        "STAR_WINDOW_MIN": "61",
        "STAR_SLIDE_MIN": "2",
        "BOT_WINDOW_MIN": "3",
        "MIX_WINDOW_MIN": "7",
        "WATERMARK_MIN": "11",
        "TRIGGER_INTERVAL": "4 seconds",
        "REPORT_INTERVAL_SEC": "12",
        "CHECKPOINT_DIR": "/tmp/checkpoints",
        "OUTPUT_DIR": "/tmp/output",
        "THRIFT_PORT": "10055",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)

    import importlib
    module = importlib.reload(config)
    assert module.KAFKA_BOOTSTRAP == "broker.test:9092"
    assert module.KEPT_TOPIC == "kept.test"
    assert module.DROPPED_TOPIC == "dropped.test"
    assert module.STARTING_OFFSETS == "latest"
    assert module.STAR_WINDOW_MIN == 61
    assert module.STAR_SLIDE_MIN == 2
    assert module.BOT_WINDOW_MIN == 3
    assert module.MIX_WINDOW_MIN == 7
    assert module.WATERMARK_MIN == 11
    assert module.TRIGGER_INTERVAL == "4 seconds"
    assert module.REPORT_INTERVAL_SEC == 12
    assert module.CHECKPOINT_DIR == "/tmp/checkpoints"
    assert module.OUTPUT_DIR == "/tmp/output"
    assert module.THRIFT_PORT == "10055"
    for key in values:
        monkeypatch.delenv(key)
    importlib.reload(module)

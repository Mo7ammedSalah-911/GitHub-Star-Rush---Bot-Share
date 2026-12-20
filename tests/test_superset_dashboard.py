import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_dashboard_counts_views_and_refresh():
    text = (ROOT / "superset" / "create_dashboard.py").read_text(encoding="utf-8")
    tree = ast.parse(text)
    datasets_node = None
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "DATASETS":
                    datasets_node = node.value
    assert isinstance(datasets_node, ast.Dict)
    assert len(datasets_node.keys) == 10
    assert 'DASHBOARD_SLUG = "github-star-rush"' in text
    assert "Auto-refresh 10 s" in text
    chart_keys = set(re.findall(r'c\["([^"]+)"\]\s*=', text))
    assert len(chart_keys) == 16, chart_keys

    datasets_start = text.index("DATASETS = {")
    datasets_end = text.index("\n}\n\n# Colours", datasets_start)
    sql = text[datasets_start:datasets_end]
    allowed = {"star_rush","top_repos","top_repos_all","hot_repos","repo_count","bot_share","event_mix","dropped_events"}
    views = set(re.findall(r"global_temp\.([A-Za-z_][A-Za-z0-9_]*)", sql))
    assert views <= allowed

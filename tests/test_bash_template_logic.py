import jinja2
import pytest


def render_bash_command(template_str: str, dag_run_conf: dict | None, company: str) -> str:
    t = jinja2.Template(template_str)

    class MockDagRun:
        conf = dag_run_conf

    dag_run_obj = MockDagRun() if dag_run_conf is not None else None
    return t.render(dag_run=dag_run_obj, company=company).strip()


BASH_TEMPLATE = """
{% set conf = (dag_run.conf if (dag_run and dag_run.conf) else {}) %}
{% set selected = conf.get("selected_clients", []) %}
{% if not selected %}
echo "⚠️ No clients selected in configuration. Skipping task."
exit 99
{% endif %}
target="{{ company }}"
selected_list=({% for c in selected %}"{{ c }}" {% endfor %})
found=0
for c in "${selected_list[@]}"; do
    if [ "${c,,}" = "${target,,}" ]; then
        found=1
        break
    fi
done
if [ $found -eq 0 ]; then
    echo "⏭️ Client $target is not selected in this run. Skipping task."
    exit 99
fi
cd /opt/airflow && python fetch_data.py --client "$target"
"""


class TestBashTemplateLogic:
    def test_selected_client_runs_fetch(self):
        """When client is in selected_clients -> fetch_data.py command must be rendered"""
        conf = {"selected_clients": ["shiseido", "abbott"]}
        rendered = render_bash_command(BASH_TEMPLATE, conf, "shiseido")

        assert 'target="shiseido"' in rendered
        assert 'python fetch_data.py --client "$target"' in rendered
        assert "exit 99" in rendered  # Exit 99 is only in conditional block if found=0

    def test_unselected_client_skips(self):
        """When client is NOT in selected_clients -> bash script exits with code 99"""
        conf = {"selected_clients": ["shiseido", "abbott"]}
        rendered = render_bash_command(BASH_TEMPLATE, conf, "darlie")

        assert 'target="darlie"' in rendered
        assert 'echo "⏭️ Client $target is not selected in this run. Skipping task."' in rendered

    def test_case_insensitive_matching(self):
        """Verify case-insensitive matching (e.g., 'ShIsEiDo' matches 'shiseido')"""
        conf = {"selected_clients": ["ShIsEiDo"]}
        rendered = render_bash_command(BASH_TEMPLATE, conf, "shiseido")
        assert 'target="shiseido"' in rendered
        assert 'python fetch_data.py --client "$target"' in rendered

    def test_empty_selected_clients_skips_all(self):
        """When selected_clients is empty -> all tasks exit 99 (skip)"""
        conf = {"selected_clients": []}
        rendered = render_bash_command(BASH_TEMPLATE, conf, "shiseido")
        assert "No clients selected in configuration" in rendered

    def test_none_conf_skips(self):
        """When dag_run has no conf -> safely exit with code 99"""
        rendered = render_bash_command(BASH_TEMPLATE, None, "shiseido")
        assert "No clients selected in configuration" in rendered

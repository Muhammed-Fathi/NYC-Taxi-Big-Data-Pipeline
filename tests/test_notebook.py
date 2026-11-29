"""Structural tests for the main notebook (validity + required sections)."""
import pytest

NB_PATH = "notebooks/NYC_Taxi_Big_Data.ipynb"
REQUIRED_SECTIONS = [
    "Project Introduction", "Dataset Description", "Pipeline Architecture",
    "Data Quality and Cleaning", "Spark SQL Business Analysis",
    "Random Forest Regression", "Model Persistence",
    "Spark Structured Streaming", "Real-Time Predictions",
    "Apache Airflow Orchestration", "Spark UI Monitoring",
    "Final Conclusions",
]


@pytest.fixture(scope="module")
def nb():
    pytest.importorskip("nbformat")
    import nbformat
    return nbformat.read(NB_PATH, as_version=4)


def test_notebook_is_valid(nb):
    errors = nb["cells"]  # nbformat.read raises on invalid structure
    assert len(errors) > 0


def test_notebook_has_code_and_markdown(nb):
    kinds = {c["cell_type"] for c in nb["cells"]}
    assert "code" in kinds
    assert "markdown" in kinds


def test_notebook_contains_required_sections(nb):
    md = "\n".join("".join(c.get("source", [])) for c in nb["cells"] if c["cell_type"] == "markdown")
    for section in REQUIRED_SECTIONS:
        assert section in md, f"notebook missing section: {section}"


def test_notebook_no_hardcoded_personal_paths(nb):
    forbidden = ["/Users/", "C:\\\\Users", "/home/"]
    src = "\n".join("".join(c.get("source", [])) for c in nb["cells"])
    for token in forbidden:
        assert token not in src, f"notebook contains hardcoded path token: {token}"

def test_notebook_html_export(nb):
    """Render the notebook without execution; catch Markdown parser incompatibility."""
    from nbconvert import HTMLExporter

    html, _ = HTMLExporter().from_notebook_node(nb)
    assert "Project Introduction" in html
    assert "Spark Structured Streaming" in html

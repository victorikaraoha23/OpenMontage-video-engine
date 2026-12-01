import pytest
from pydantic import ValidationError

from runtime.models import ProductionRequest


def test_production_request_generates_job_id():
    request = ProductionRequest(
        project_id="project-001",
        pipeline_type="animated-explainer",
        title="AI automation explainer",
    )
    assert request.job_id.startswith("job_")
    assert request.mode == "full_auto"
    assert request.approval_mode == "human_review"


@pytest.mark.parametrize("value", ["../escape", "folder/job", "bad id", ""])
def test_production_request_rejects_unsafe_project_ids(value):
    with pytest.raises(ValidationError):
        ProductionRequest(
            project_id=value,
            pipeline_type="animated-explainer",
            title="Unsafe project",
        )


def test_production_request_rejects_unknown_fields():
    with pytest.raises(ValidationError):
        ProductionRequest(
            project_id="project-001",
            pipeline_type="animated-explainer",
            title="Unknown field",
            run_shell=True,
        )

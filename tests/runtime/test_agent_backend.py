from __future__ import annotations

import json

import pytest

from runtime.agent_backend import AgentBackendError, OpenAICompatibleAgentBackend
from runtime.executor import StageContext, StageResult
from runtime.models import ProductionRequest, StagePlan
from tools.base_tool import ToolResult


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return FakeResponse(self.responses.pop(0))


class FakeTool:
    name = "allowed_research"
    capability = "research"
    best_for = ["structured research"]
    input_schema = {
        "type": "object",
        "properties": {"query": {"type": "string"}},
        "required": ["query"],
        "additionalProperties": False,
    }

    def __init__(self):
        self.calls = []

    def execute(self, arguments):
        self.calls.append(arguments)
        return ToolResult(success=True, data={"matches": ["source A"]})


@pytest.fixture
def context(tmp_path):
    job = type(
        "Job",
        (),
        {
            "job_id": "job_test",
            "project_id": "project_test",
            "request": type(
                "Request",
                (),
                {"pipeline_type": "animated-explainer", "mode": "full_auto", "title": "Test"},
            )(),
        },
    )()
    stage = StagePlan(
        name="research",
        produces=["research_brief"],
        success_criteria=["Use evidence"],
    )
    return StageContext(
        job=job,
        stage=stage,
        project_dir=tmp_path,
        user_input={"topic": "AI agents"},
        prior_artifacts={},
        pipeline_manifest={},
    )


def _tool_call(name="allowed_research", arguments=None):
    return {
        "choices": [
            {
                "message": {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": json.dumps(arguments or {"query": "AI agents"}),
                            },
                        }
                    ],
                }
            }
        ]
    }


def _final_response():
    return {
        "choices": [
            {
                "message": {
                    "role": "assistant",
                    "content": json.dumps(
                        {
                            "artifacts": {"research_brief": {"topic": "AI agents"}},
                            "summary": "Research prepared",
                            "metadata": {"source_count": 1},
                        }
                    ),
                }
            }
        ]
    }


def test_backend_executes_only_exposed_tool_and_validates_artifact(
    context, monkeypatch
):
    import schemas.artifacts

    validated = []
    monkeypatch.setattr(
        schemas.artifacts,
        "validate_artifact",
        lambda name, data: validated.append((name, data)),
    )
    tool = FakeTool()
    session = FakeSession([_tool_call(), _final_response()])
    backend = OpenAICompatibleAgentBackend(
        api_key="test-key",
        model="test-model",
        session=session,
    )

    result = backend.execute_stage(
        context, instructions="Research carefully.", tools={tool.name: tool}
    )

    assert isinstance(result, StageResult)
    assert tool.calls == [{"query": "AI agents"}]
    assert validated == [("research_brief", {"topic": "AI agents"})]
    assert len(session.calls) == 2
    assert session.calls[0][1]["json"]["tools"][0]["function"]["name"] == tool.name


def test_backend_rejects_tool_not_in_allowlist(context):
    session = FakeSession([_tool_call(name="admin_delete_everything")])
    backend = OpenAICompatibleAgentBackend(
        api_key="test-key", model="test-model", session=session
    )

    with pytest.raises(AgentBackendError, match="not authorized"):
        backend.execute_stage(context, instructions="", tools={})


def test_backend_rejects_invalid_tool_arguments(context):
    session = FakeSession([_tool_call(arguments={"unexpected": "field"})])
    backend = OpenAICompatibleAgentBackend(
        api_key="test-key", model="test-model", session=session
    )

    with pytest.raises(AgentBackendError, match="Invalid arguments"):
        backend.execute_stage(
            context, instructions="", tools={"allowed_research": FakeTool()}
        )


def test_backend_rejects_artifact_that_fails_schema(context, monkeypatch):
    import schemas.artifacts

    def fail_validation(name, data):
        raise __import__("jsonschema").ValidationError("missing required field")

    monkeypatch.setattr(schemas.artifacts, "validate_artifact", fail_validation)
    backend = OpenAICompatibleAgentBackend(
        api_key="test-key",
        model="test-model",
        session=FakeSession([_final_response()]),
    )

    with pytest.raises(AgentBackendError, match="failed schema validation"):
        backend.execute_stage(context, instructions="", tools={})


def test_backend_requires_explicit_credentials_and_model(context):
    backend = OpenAICompatibleAgentBackend(api_key="", model="")
    with pytest.raises(AgentBackendError, match="API_KEY"):
        backend.execute_stage(context, instructions="", tools={})


def test_backend_rejects_unexpected_final_result_fields(context):
    payload = _final_response()
    payload["choices"][0]["message"]["content"] = json.dumps(
        {
            "artifacts": {"research_brief": {"topic": "AI agents"}},
            "summary": "Research prepared",
            "metadata": {},
            "extra": "not allowed",
        }
    )
    backend = OpenAICompatibleAgentBackend(
        api_key="test-key",
        model="test-model",
        session=FakeSession([payload]),
    )

    with pytest.raises(AgentBackendError, match="exactly artifacts"):
        backend.execute_stage(context, instructions="", tools={})


def test_backend_retries_transient_provider_status_before_tool_execution(context, monkeypatch):
    import schemas.artifacts
    monkeypatch.setattr(schemas.artifacts, "validate_artifact", lambda name, data: None)
    class StatusResponse(FakeResponse):
        def __init__(self, payload, status_code):
            super().__init__(payload)
            self.status_code = status_code

        def raise_for_status(self):
            if self.status_code >= 400:
                import requests
                raise requests.HTTPError(f"HTTP {self.status_code}")

    class RetrySession:
        def __init__(self):
            self.calls = 0

        def post(self, url, **kwargs):
            self.calls += 1
            if self.calls == 1:
                return StatusResponse({}, 503)
            return StatusResponse(_final_response(), 200)

    session = RetrySession()
    backend = OpenAICompatibleAgentBackend(api_key="test-key", model="test-model", session=session, max_retries=1, retry_delay_seconds=0)
    result = backend.execute_stage(context, instructions="", tools={})
    assert isinstance(result, StageResult)
    assert session.calls == 2


def test_backend_does_not_retry_permanent_provider_error(context):
    class StatusResponse(FakeResponse):
        status_code = 400
        def raise_for_status(self):
            import requests
            raise requests.HTTPError("HTTP 400")

    class PermanentFailureSession:
        calls = 0
        def post(self, url, **kwargs):
            self.calls += 1
            return StatusResponse({})

    session = PermanentFailureSession()
    backend = OpenAICompatibleAgentBackend(api_key="test-key", model="test-model", session=session, max_retries=3, retry_delay_seconds=0)
    with pytest.raises(AgentBackendError, match="provider request failed"):
        backend.execute_stage(context, instructions="", tools={})
    assert session.calls == 1


def test_backend_enforces_stage_execution_budget(context, monkeypatch):
    import runtime.agent_backend as backend_module
    ticks = iter([10.0, 12.0])
    monkeypatch.setattr(backend_module.time, "monotonic", lambda: next(ticks))
    session = FakeSession([_final_response()])
    backend = OpenAICompatibleAgentBackend(
        api_key="test-key", model="test-model", session=session,
        max_stage_seconds=1, max_retries=0,
    )
    with pytest.raises(AgentBackendError, match="execution budget"):
        backend.execute_stage(context, instructions="", tools={})
    assert session.calls == []

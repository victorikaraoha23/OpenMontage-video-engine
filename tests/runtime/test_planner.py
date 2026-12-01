from runtime.planner import build_execution_plan


def test_planner_loads_existing_pipeline_manifest():
    plan = build_execution_plan("framework-smoke")

    assert plan.pipeline_type == "framework-smoke"
    assert plan.stages
    assert all(stage.name for stage in plan.stages)

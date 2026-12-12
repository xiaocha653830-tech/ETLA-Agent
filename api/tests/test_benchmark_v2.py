"""v2.0 P3 Agentic Benchmark v2 评测集测试。"""

from app.services.benchmark import load_dataset, run_benchmark


def test_benchmark_v2_injected_passes_with_agent_metrics():
    dataset = load_dataset("v2")
    assert len(dataset.cases) == 12
    assert len(dataset.guardrails) == 7

    report = run_benchmark(dataset, backend="injected")
    assert report.passed is True
    assert report.cases_total == 12
    assert report.cases_passed == 12
    assert report.guardrail_rate == 1.0
    assert report.avg_tool_calls > 0
    assert report.self_repair_cases == 1
    assert report.self_repair_succeeded == 1
    assert report.avg_repair_rounds > 0

    by_id = {outcome.case_id: outcome for outcome in report.outcomes}
    assert by_id["agent-01"].tool_calls_count == 2
    assert by_id["agent-02"].repair_attempts == 1
    assert by_id["agent-03"].status == "unsupported"
    assert by_id["agent-04"].tool_calls_count == 1

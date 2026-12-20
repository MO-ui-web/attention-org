"""One tiny real DeepSeek call to validate the provider adapter."""

from __future__ import annotations

import json

from attention_org.models import AgentCallInput
from attention_org.providers import DeepSeekProvider


def main() -> None:
    provider = DeepSeekProvider()
    request = AgentCallInput(
        run_id="probe",
        work_id="probe-work",
        step_id="probe-step",
        agent_id="probe-agent",
        system_prompt="Return exactly one JSON object and nothing else.",
        user_prompt='Return JSON exactly like {"ok": true, "message": "hello"}.',
        model="deepseek-flash",
        max_output_tokens=80,
        temperature=0.0,
        provider="deepseek",
    )
    result = provider.run_step(request)
    print(result.text)
    print(json.dumps(result.usage.__dict__, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

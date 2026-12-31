#!/usr/bin/env python3
"""
Crucible Real LLM Coding Agent (`--agent-program ./scripts/llm_agent.py`)

Reads Crucible's stdin JSON:
  { "attempt": <int>, "previous_failure": <FailureTrace | null> }

Uses a real LLM (auto-detects Gemini API, local Claude Code CLI, or OpenAI API)
to patch an isolated copy of `crates/demo-service/src/lib.rs`, compiles a fresh
`demo-service` binary with `cargo build`, and emits `AgentProposal` JSON on stdout:
  { "candidate_name": "...", "binary": "/path/to/bin", "env": {}, "summary": "..." }
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
WORK_DIR = Path(os.environ.get("CRUCIBLE_AGENT_WORKDIR", "/tmp/crucible-llm-work"))
TARGET_DIR = Path(os.environ.get("CRUCIBLE_AGENT_TARGET_DIR", "/tmp/crucible-llm-target"))


def log(msg: str) -> None:
    print(f"[llm-agent] {msg}", file=sys.stderr, flush=True)


def init_scratch_workspace(attempt: int) -> Path:
    """Create (on attempt 1) or reuse an isolated workspace copy so the real repo stays clean."""
    if attempt == 1 and WORK_DIR.exists():
        shutil.rmtree(WORK_DIR)

    if not WORK_DIR.exists():
        WORK_DIR.mkdir(parents=True, exist_ok=True)
        for name in ("Cargo.toml", "Cargo.lock"):
            src = REPO_ROOT / name
            if src.exists():
                shutil.copy2(src, WORK_DIR / name)

        crates_dst = WORK_DIR / "crates"
        crates_dst.mkdir(parents=True, exist_ok=True)
        for entry in (REPO_ROOT / "crates").iterdir():
            dst = crates_dst / entry.name
            if entry.name == "demo-service":
                shutil.copytree(entry, dst)
            else:
                os.symlink(entry, dst)

    return WORK_DIR / "crates" / "demo-service" / "src" / "lib.rs"


def detect_provider(requested: str) -> str:
    if requested != "auto":
        return requested
    if os.environ.get("GEMINI_API_KEY"):
        return "gemini"
    if shutil.which("claude") and (Path.home() / ".claude" / ".credentials.json").exists():
        return "claude"
    if os.environ.get("OPENAI_API_KEY"):
        return "openai"
    raise RuntimeError(
        "No LLM backend available. Either sign in to `claude` (already on boxd VMs), "
        "or set GEMINI_API_KEY (free tier at aistudio.google.com) / OPENAI_API_KEY."
    )


def call_claude(prompt: str, model: str) -> str:
    cmd = ["claude", "-p", "--output-format", "text"]
    if model:
        cmd.extend(["--model", model])
    proc = subprocess.run(
        cmd,
        input=prompt,
        text=True,
        capture_output=True,
        timeout=90,
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr.strip() or proc.stdout.strip() or "unknown error")
        raise RuntimeError(f"claude CLI failed ({proc.returncode}): {detail}")
    return proc.stdout


def _extract_interaction_text(data: dict) -> str:
    parts: list[str] = []
    for step in data.get("steps", []):
        if step.get("type") == "model_output":
            for item in step.get("content", []):
                if item.get("type") == "text" and item.get("text"):
                    parts.append(item["text"])
    if not parts:
        for item in data.get("outputs", []):
            if item.get("type") == "text" and item.get("text"):
                parts.append(item["text"])
    if not parts:
        raise RuntimeError(f"Gemini Interactions API returned no text output: {json.dumps(data)[:500]}")
    return "\n".join(parts)


def call_gemini(prompt: str, model: str, attempt: int) -> str:
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY is not set")
    m = model or "gemini-3.5-flash-lite"
    url = "https://generativelanguage.googleapis.com/v1beta/interactions"
    payload: dict = {
        "model": m,
        "input": prompt,
        "generation_config": {"temperature": 0.1},
    }
    id_file = WORK_DIR / "gemini_interaction_id.txt"
    if attempt > 1 and id_file.exists():
        prev_id = id_file.read_text(encoding="utf-8").strip()
        if prev_id:
            payload["previous_interaction_id"] = prev_id

    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "x-goog-api-key": api_key,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"Gemini API HTTP {e.code}: {e.read().decode('utf-8', 'replace')}") from e

    if data.get("id"):
        id_file.write_text(str(data["id"]), encoding="utf-8")
    return _extract_interaction_text(data)


def call_openai(prompt: str, model: str) -> str:
    api_key = os.environ.get("OPENAI_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("OPENAI_API_KEY is not set")
    m = model or "gpt-4o-mini"
    payload = {
        "model": m,
        "temperature": 0.1,
        "response_format": {"type": "json_object"},
        "messages": [{"role": "user", "content": prompt}],
    }
    req = urllib.request.Request(
        "https://api.openai.com/v1/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"OpenAI API HTTP {e.code}: {e.read().decode('utf-8', 'replace')}") from e
    return data["choices"][0]["message"]["content"]


def extract_json_object(raw: str) -> dict:
    text = raw.strip()
    # Strip optional markdown code fences
    fence = re.search(r"```(?:json)?\s*(\{.*\})\s*```", text, re.DOTALL)
    if fence:
        text = fence.group(1)
    else:
        start = text.find("{")
        end = text.rfind("}")
        if start != -1 and end != -1 and end > start:
            text = text[start : end + 1]
    return json.loads(text)


def build_prompt(attempt: int, previous_failure: dict | None, source: str, demo_bug_first: bool) -> str:
    if attempt == 1 and demo_bug_first:
        task = (
            "Task (Attempt 1 — demo fault injection):\n"
            "1. Optimize `report()` in `crates/demo-service/src/lib.rs` by removing the `tokio::time::sleep` delay.\n"
            "2. Intentionally introduce a subtle off-by-1 debit bug in `transfer()` (`let debit = amount + 1;` for all variants) "
            "so Crucible's shadow Diff Oracle can catch it and feed back a FailureTrace on Attempt 2.\n"
        )
    elif previous_failure is not None:
        task = (
            f"Task (Attempt {attempt} — self-healing from Crucible FailureTrace):\n"
            "Your previous candidate build was rolled back by Crucible's Diff Oracle with zero user errors.\n"
            "Inspect the exact FailureTrace below, diagnose the bug in `crates/demo-service/src/lib.rs`, "
            "fix it so responses and balance conservation match the incumbent, AND keep `report()` fast (no sleep delay).\n\n"
            f"FailureTrace JSON:\n{json.dumps(previous_failure, indent=2)}\n"
        )
    else:
        task = (
            f"Task (Attempt {attempt}):\n"
            "Optimize `report()` in `crates/demo-service/src/lib.rs` by removing the artificial `tokio::time::sleep` delay "
            "while preserving exact JSON response schemas and strict balance conservation in `transfer()`.\n"
        )

    return (
        "You are an autonomous Rust coding agent driving Crucible (a CoW-forked JIT service engine).\n"
        "Respond with ONLY a valid JSON object (no prose outside JSON) matching this schema:\n"
        '{\n'
        '  "summary": "concise 1-sentence diagnosis and code change",\n'
        '  "edits": [\n'
        '    { "find": "exact verbatim substring from lib.rs", "replace": "replacement Rust code" }\n'
        '  ]\n'
        '}\n\n'
        "Rules:\n"
        "- Each `find` string MUST match verbatim in the provided `lib.rs`.\n"
        "- Keep edits minimal so `cargo build -p demo-service --bin demo-service` succeeds cleanly.\n"
        "- Do not change HTTP routes or JSON field names.\n\n"
        f"{task}\n"
        "Current `crates/demo-service/src/lib.rs`:\n"
        "```rust\n"
        f"{source}\n"
        "```\n"
    )


def apply_edits(lib_rs: Path, edits: list[dict]) -> None:
    content = lib_rs.read_text(encoding="utf-8")
    if not edits:
        raise RuntimeError("LLM returned zero edits")
    for idx, edit in enumerate(edits):
        find = edit.get("find", "")
        replace = edit.get("replace", "")
        if not find or find not in content:
            raise RuntimeError(f"edit #{idx + 1} `find` block did not match lib.rs")
        content = content.replace(find, replace, 1)
    lib_rs.write_text(content, encoding="utf-8")


def compile_candidate(attempt: int) -> Path:
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(TARGET_DIR)
    log(f"compiling demo-service for attempt {attempt}...")
    proc = subprocess.run(
        ["cargo", "build", "-p", "demo-service", "--bin", "demo-service"],
        cwd=WORK_DIR,
        env=env,
        text=True,
        capture_output=True,
        timeout=120,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build failed:\n{proc.stderr[-1500:]}")

    built = TARGET_DIR / "debug" / "demo-service"
    out_dir = WORK_DIR / "bin"
    out_dir.mkdir(parents=True, exist_ok=True)
    versioned = out_dir / f"demo-service-v{attempt}"
    shutil.copy2(built, versioned)
    os.chmod(versioned, 0o755)
    return versioned


def main() -> int:
    parser = argparse.ArgumentParser(description="Crucible real LLM rewrite + compile agent")
    parser.add_argument("--provider", default="auto", choices=["auto", "claude", "gemini", "openai"])
    parser.add_argument("--model", default="", help="Optional model override (e.g. haiku, gemini-3.5-flash-lite)")
    parser.add_argument(
        "--demo-bug-first",
        action="store_true",
        help="On attempt 1, inject a subtle transfer debit bug so Crucible demonstrates rollback -> LLM self-heal",
    )
    args = parser.parse_args()

    payload = json.load(sys.stdin)
    attempt = int(payload.get("attempt", 1))
    previous_failure = payload.get("previous_failure")

    provider = detect_provider(args.provider)
    model = args.model or ("haiku" if provider == "claude" else "")
    log(f"attempt={attempt} provider={provider} model={model or 'default'}")

    lib_rs = init_scratch_workspace(attempt)
    source = lib_rs.read_text(encoding="utf-8")
    prompt = build_prompt(attempt, previous_failure, source, args.demo_bug_first)

    if provider == "claude":
        raw = call_claude(prompt, model)
    elif provider == "gemini":
        raw = call_gemini(prompt, model, attempt)
    else:
        raw = call_openai(prompt, model)

    plan = extract_json_object(raw)
    summary = str(plan.get("summary", f"LLM code rewrite (attempt {attempt})")).strip()
    edits = plan.get("edits", [])

    apply_edits(lib_rs, edits)
    binary_path = compile_candidate(attempt)

    proposal = {
        "candidate_name": f"cand-llm-v{attempt}",
        "binary": str(binary_path),
        "env": {},
        "summary": f"[{provider}] {summary}",
    }
    print(json.dumps(proposal), flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        log(f"ERROR: {exc}")
        sys.exit(1)

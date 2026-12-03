"""
Env templates must not carry inline comments after a value (``KEY=  # note``): python-dotenv and
docker compose may load the comment as the value, which for a blank secret means a bogus token
(trender had this bug). Secrets that start with ``#`` are treated as unset, and only the key name
is logged.
"""
import logging
import re
from pathlib import Path

import pytest

from src.config import get_settings, secret_env

REPO = Path(__file__).resolve().parents[2]
TEMPLATES = [REPO / ".env.example", REPO / "backend" / ".env.example"]
# A (possibly commented-out) assignment followed by whitespace and a "#" on the same line.
INLINE_COMMENT = re.compile(r"^\s*#?\s*([A-Z][A-Z0-9_]*)=.*\s#")


@pytest.mark.parametrize("template", TEMPLATES, ids=lambda p: str(p.relative_to(REPO)))
def test_no_assignment_in_the_templates_has_an_inline_comment(template):
    bad = [f"{n}: {line}" for n, line in enumerate(template.read_text().splitlines(), 1)
           if INLINE_COMMENT.match(line)]
    assert not bad, "put the comment on its own line:\n" + "\n".join(bad)


def test_a_secret_that_is_really_a_comment_counts_as_unset(monkeypatch, caplog):
    monkeypatch.setenv("TRENDER_INGEST_TOKEN", "# paste the token here")
    with caplog.at_level(logging.WARNING):
        assert secret_env("TRENDER_INGEST_TOKEN") is None
        assert get_settings().trender_ingest_token is None
    assert "TRENDER_INGEST_TOKEN" in caplog.text
    assert "paste the token" not in caplog.text


def test_secret_env_trims_and_keeps_real_values(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "  sk-abc  ")
    assert secret_env("ANTHROPIC_API_KEY") == "sk-abc"
    monkeypatch.setenv("ANTHROPIC_API_KEY", "")
    assert secret_env("ANTHROPIC_API_KEY") is None
    monkeypatch.delenv("ANTHROPIC_API_KEY")
    assert secret_env("ANTHROPIC_API_KEY") is None


def test_llm_key_that_is_a_comment_is_reported_missing(monkeypatch):
    from src.services.llm_factory import _require_api_key

    monkeypatch.setenv("ANTHROPIC_API_KEY", "#")
    with pytest.raises(ValueError, match="ANTHROPIC_API_KEY"):
        _require_api_key("anthropic")


def test_token_file_whose_first_line_is_a_comment_is_no_token(tmp_path, monkeypatch):
    path = tmp_path / "token"
    path.write_text("# put the token on this line\n")
    monkeypatch.delenv("TRENDER_INGEST_TOKEN", raising=False)
    monkeypatch.setenv("TRENDER_INGEST_TOKEN_FILE", str(path))
    assert get_settings().trender_ingest_token is None

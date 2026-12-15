"""P0-1：JWT 默认占位密钥与非开发环境配置安全校验测试。"""

import pytest
from pydantic import ValidationError

from app.core.config import DEV_DEFAULT_SECRET_KEY, Settings


def test_dev_env_allows_default_secret_key():
    cfg = Settings(
        _env_file=None,
        app_env="dev",
        app_secret_key=DEV_DEFAULT_SECRET_KEY,
    )
    assert cfg.app_secret_key == DEV_DEFAULT_SECRET_KEY


@pytest.mark.parametrize("env_name", ["prod", "production", "staging"])
def test_non_dev_env_rejects_builtin_default_secret_key(env_name: str):
    with pytest.raises(ValidationError, match="禁止使用默认占位"):
        Settings(
            _env_file=None,
            app_env=env_name,
            app_secret_key=DEV_DEFAULT_SECRET_KEY,
        )


def test_non_dev_env_rejects_empty_or_short_secret_key():
    with pytest.raises(ValidationError, match="不能为空"):
        Settings(_env_file=None, app_env="prod", app_secret_key="   ")

    with pytest.raises(ValidationError, match="长度不足 32 字节"):
        Settings(_env_file=None, app_env="prod", app_secret_key="too-short-secret")


def test_non_dev_env_accepts_explicit_strong_secret_key():
    strong = "prod-random-secret-key-at-least-32-bytes-long-9f8e7d6c"
    cfg = Settings(_env_file=None, app_env="prod", app_secret_key=strong)
    assert cfg.app_secret_key == strong

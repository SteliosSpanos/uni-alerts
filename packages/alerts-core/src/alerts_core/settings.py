from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class CoreSettings(BaseSettings):
    """Settings every service needs. Read from env vars, then .env"""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: SecretStr
    log_level: str = "INFO"


class QueueSettings(BaseSettings):
    """For services that use the Redis queue. Kept apart from CoreSettings so the migration Job and the API don't need REDIS_URL"""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    redis_url: SecretStr

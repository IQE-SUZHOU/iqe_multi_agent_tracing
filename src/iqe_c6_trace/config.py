from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="C6_", env_file=".env", extra="ignore")

    database_url: str = "postgresql://c6:c6@127.0.0.1:5432/c6"
    api_tokens: str = ""
    allow_insecure: bool = False
    amqp_url: str = ""
    amqp_enabled: bool = False
    amqp_cmd_exchange: str = "ci.cmd"
    amqp_result_exchange: str = "ci.result"
    amqp_event_exchange: str = "ci.event"
    amqp_cmd_queue: str = "q.c6.cmd"
    amqp_result_queue: str = "q.c6.results"
    amqp_event_queue: str = "q.c6.events"
    amqp_prefetch: int = 1
    content_max_bytes: int = 64 * 1024 * 1024
    otlp_max_bytes: int = 16 * 1024 * 1024
    query_page_size: int = 200

    @property
    def token_set(self) -> set[str]:
        return {item.strip() for item in self.api_tokens.split(",") if item.strip()}


@lru_cache
def get_settings() -> Settings:
    return Settings()

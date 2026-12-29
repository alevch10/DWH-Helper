from typing import Optional

from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import BaseModel, ConfigDict, Field, field_validator


class DBSettings(BaseModel):
    """Data Warehouse settings."""

    name: str
    user: str
    password: str
    host: str
    port: int
    max_params_per_query: int
    max_rows_per_insert: int
    safety_factor: float
    minconn: int = 1
    maxconn: int = 10


class AppMetricaSettings(BaseModel):
    """AppMetrica integration settings."""

    base_url: str
    application_id: str
    poll_interval_seconds: int
    poll_timeout_seconds: int


class YandexOAuthSettings(BaseModel):
    """Yandex OAuth settings for user authentication."""

    client_id: str
    client_secret: str


class YandexMetricaSettings(BaseModel):
    """Yandex.Metrica integration settings."""

    base_url: str
    default_fields: str
    booking_domain: str
    target_netloc: str = Field(description="Список netloc через запятую")
    target_path: str = Field(description="Список путей через запятую")
    target_scheme: Optional[str] = Field(
        default="", description="Список схем через запятую"
    )
    target_params: Optional[str] = Field(
        default="", description="Список параметров через запятую"
    )
    target_query: Optional[str] = Field(
        default="", description="Список query-параметров через запятую"
    )
    target_fragment: Optional[str] = Field(
        default="", description="Список фрагментов через запятую"
    )

    def get_target_netloc_list(self) -> list[str]:
        return [x.strip() for x in self.target_netloc.split(",") if x.strip()]

    def get_target_path_list(self) -> list[str]:
        return [x.strip() for x in self.target_path.split(",") if x.strip()]

    def get_target_scheme_list(self) -> list[str]:
        return [x.strip() for x in self.target_scheme.split(",") if x.strip()]

    def get_target_params_list(self) -> list[str]:
        return [x.strip() for x in self.target_params.split(",") if x.strip()]

    def get_target_query_list(self) -> list[str]:
        return [x.strip() for x in self.target_query.split(",") if x.strip()]

    def get_target_fragment_list(self) -> list[str]:
        return [x.strip() for x in self.target_fragment.split(",") if x.strip()]


class S3Settings(BaseModel):
    """AWS S3 storage settings."""

    access_key_id: str
    secret_access_key: str
    region: str
    endpoint_url: str
    bucket_name: str


class LoggingSettings(BaseModel):
    """Logging configuration."""

    level: str = "INFO"
    format: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"


class ZammadSettings(BaseModel):
    """Zammad API connection settings."""

    base_url: str
    api_token: str
    verify_ssl: bool = False


class OllamaSettings(BaseModel):
    """Ollama LLM settings."""

    base_url: str
    model: str = "qwen3.8:27b"
    delay: float = 15.0
    concurrency: int = 2
    timeout: int = 600
    num_ctx: int = 16384
    max_conv_chars: int = 8000

    @field_validator("delay", mode="before")
    @classmethod
    def default_delay(cls, v):
        if v is None or v == "":
            return 15.0
        return v


class ZammadAISettings(BaseModel):
    """Zammad AI classification pipeline settings."""

    enabled: bool = False
    service_token: str = ""
    schema_name: str = "zammad_ai"
    dedup_window_days: int = 1
    classify_since_date: str = "2026-07-01"
    batch_limit: int = 0
    ignore_subjects: str = "Undelivered Mail.*,Недоставленное сообщение,mailer-daemon,Delivery Status Notification,Your mailbox is almost full,Запрос отправки обследования по email,Запрос отправки анализа по email,Запрос отправки заключения врача по email,Обратная связь по функционалу FAQ.*"
    spam_subjects: str = ""
    review_every: int = 200

    # --- База знаний (kb_articles) ---
    kb_coverage_threshold: float = 0.8  # порог коэффициента стандартности для покрытия ИИ
    kb_min_basis: int = 10  # мин. число обращений по теме для значимого коэффициента
    kb_sample_tickets: int = 30  # сколько обращений скармливать LLM на синтез статьи
    kb_update_limit: int = 5  # сколько новых/обновлённых статей за один прогон update-docs

    # --- Авторасширение таксономии (этап в конце /process) ---
    taxonomy_autogrow_min_count: int = 5  # мин. число тикетов с предложением темы для создания узла

    write_enabled: bool = False
    digital_products_tag: str = "Вопрос по цифровым продуктам"
    tech_messages_tag: str = "Технические сообщения"
    spam_tag: str = "spam"
    duplicate_tag: str = "Дубликат"


class BitrixSettings(BaseModel):
    """Bitrix24 alerts and personal chat relay."""

    work_webhook_url: str = Field(default="", repr=False)
    legacy_task_add: bool = False
    tickets_enabled: bool = False
    project_id: int = 351
    operator_id: int = 0
    employee_creator: bool = False
    ai_enabled: bool = False
    ai_pages: str = ""
    ai_min_score: float = Field(default=0.55, ge=0, le=1)
    kb_site_id: int = 0
    kb_sync_enabled: bool = False
    polling_enabled: bool = False
    bot_token: str = Field(default="", repr=False)
    bot_webhook_url: str = Field(default="", repr=False)
    event_token: str = Field(default="", repr=False)
    bot_id: str = ""
    recipient_id: str = ""
    client_id: str = Field(default="", repr=False)

    alerts_enabled: bool = False
    base_url: str = "https://tasks.avaclinic.ru"
    token: str = ""
    user_id: str = ""
    chat_id: str = ""
    spike_ratio: float = 2.0
    spike_min_count: int = 15
    window_hours: int = 3
    cooldown_hours: int = 6
    tech_incident_threshold: int = 20


class AmplitudeSettings(BaseModel):
    """Amplitude API credentials for web and mobile sources."""

    web_secret_key: str
    web_client_id: str
    mobile_secret_key: str
    mobile_client_id: str


class ETLSettings(BaseModel):
    batch_size: int


class Settings(BaseSettings):
    """Application settings."""

    title: str = "DWH Helper"
    version: str = "1.0.0"
    description: str = "Product analytics data ingestion and DWH integration"
    debug: bool = False

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="",
        env_file_encoding="utf-8",
        env_nested_delimiter="_",
        env_nested_max_split=1,
        case_sensitive=False,
        extra="ignore",
    )

    db: DBSettings
    appmetrica: AppMetricaSettings
    yandexmetrica: YandexMetricaSettings
    s3: S3Settings
    logging: LoggingSettings
    amplitude: AmplitudeSettings
    yandex: YandexOAuthSettings
    etl: ETLSettings
    zammad: ZammadSettings = Field(default_factory=ZammadSettings)
    ollama: OllamaSettings = Field(default_factory=OllamaSettings)
    zammadai: ZammadAISettings = Field(default_factory=ZammadAISettings)
    bitrix: BitrixSettings = Field(default_factory=BitrixSettings)
    read_access: str = Field(validation_alias="AUTH_READ_ACCESS")
    write_access: str = Field(validation_alias="AUTH_WRITE_ACCESS")
    params_to_remove: str = Field(validation_alias="ETL_QUERY_PARAMS_TO_REMOVE")

    @field_validator(
        "read_access",
        "write_access",
        "parrams_to_remove",
        mode="after",
        check_fields=False,
    )
    @classmethod
    def parse_access_lists(cls, v):
        """Ensure read_access and write_access are strings (will parse on access)."""
        return v if isinstance(v, str) else ""

    def get_read_access_list(self) -> list[str]:
        """Get read_access as list of strings."""
        if not self.read_access:
            return []
        return [x.strip() for x in self.read_access.split(",") if x.strip()]

    def get_write_access_list(self) -> list[str]:
        """Get write_access as list of strings."""
        if not self.write_access:
            return []
        return [x.strip() for x in self.write_access.split(",") if x.strip()]

    def get_query_params_to_remove(self) -> list[str]:
        if not self.params_to_remove:
            return []
        return [x.strip() for x in self.params_to_remove.split(",") if x.strip()]


settings = Settings()

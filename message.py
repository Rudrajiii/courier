from dataclasses import dataclass , field , fields
from uuid import uuid4
from datetime import datetime

@dataclass
class Message:
    payload: dict
    id: str = field(default_factory=lambda: str(uuid4()))
    created_at: datetime = field(default_factory=datetime.now)
    retry_count: int = 0
    last_error: str | None = None
    failed_at: datetime | None = None
    next_retry_at: datetime | None = None

    def to_dict(self) -> dict:
        return {
            field.name: getattr(self , field.name)
            for field in fields(self)
        }




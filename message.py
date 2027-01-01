from dataclasses import dataclass , field , fields
from uuid import uuid4
from datetime import datetime
from utils.message_states import MessageState
from utils.transitions_mapping import ALLOWED_TRANSITIONS

@dataclass
class Message:
    payload: dict
    id: str = field(default_factory=lambda: str(uuid4()))
    created_at: datetime = field(default_factory=datetime.now)
    retry_count: int = 0
    failed_at: datetime | None = None
    failure_history: list = field(default_factory=list)
    last_error: str | None = None
    last_error_type: str | None = None
    next_retry_at: datetime | None = None
    state: MessageState = MessageState.PENDING

    @property
    def short_id(self) -> str:
        return self.id[-6:]

    def to_dict(self) -> dict:
        return {
            field.name: getattr(self , field.name)
            for field in fields(self)
        }

    def transition_to(self , new_state: MessageState) -> None:
        allowed_states = ALLOWED_TRANSITIONS[self.state]

        if new_state not in allowed_states:
            raise ValueError(
                f"Invalid state transition: "
                f"{self.state.value} -> {new_state.value}"
            )
        old_state = self.state
        self.state = new_state

        print(
            f"[STATE_CHANGE] message_id={self.short_id} "
            f"{old_state.value} -> {new_state.value}"
        )




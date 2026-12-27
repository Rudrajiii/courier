from .message_states import MessageState

ALLOWED_TRANSITIONS = {
    MessageState.PENDING: {
        MessageState.PROCESSING
    },

    MessageState.PROCESSING: {
        MessageState.COMPLETED,
        MessageState.RETRY_WAIT,
        MessageState.DEAD_LETTERED
    },

    MessageState.RETRY_WAIT: {
        MessageState.PENDING
    },

    MessageState.COMPLETED: set(),

    MessageState.DEAD_LETTERED: set()
}
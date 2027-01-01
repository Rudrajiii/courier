class TransientError(Exception):
    """
    error that might disapper if the operation is retried
    """
    pass

class PermanentError(Exception):
    """
    error that is unlikely to be suceed on retry
    """
    pass





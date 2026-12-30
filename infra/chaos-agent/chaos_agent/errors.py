"""A single error type that maps directly onto an HTTP status and a JSON body."""


class ChaosError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def bad_request(message: str) -> ChaosError:
    return ChaosError(400, message)


def forbidden(message: str) -> ChaosError:
    return ChaosError(403, message)


def not_found(message: str) -> ChaosError:
    return ChaosError(404, message)


def conflict(message: str) -> ChaosError:
    return ChaosError(409, message)


def upstream(message: str) -> ChaosError:
    return ChaosError(502, message)


def unavailable(message: str) -> ChaosError:
    return ChaosError(503, message)

"""Domain errors. Services raise these; they know nothing about HTTP.
Routers translate them into status codes."""


class UnitNotFound(Exception):
    """No unit with this id exists."""


class UnitUnavailable(Exception):
    """The unit cannot be held right now (it is held or sold)."""


class IdempotencyKeyReused(Exception):
    """This buyer already used this Idempotency-Key for a different unit."""


class EventNotProcessable(Exception):
    """A stored webhook event cannot be applied: it does not match our payload contract,
    or it refers to a hold that does not exist. Retrying will not help until someone
    looks at it."""

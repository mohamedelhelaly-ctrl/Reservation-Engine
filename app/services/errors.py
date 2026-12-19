"""Domain errors. Services raise these; they know nothing about HTTP.
Routers translate them into status codes."""


class UnitNotFound(Exception):
    """No unit with this id exists."""


class UnitUnavailable(Exception):
    """The unit cannot be held right now (it is held or sold)."""

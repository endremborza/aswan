class AswanConnectionError(Exception):
    pass


class BrokenSessionError(Exception):
    pass


class RouteStopped(Exception):
    """A route refused on at its slowest pace: no request goes out on it until
    ``aswan pace <depot> --resume``."""


class TunnelError(Exception):
    pass


# backwards-compat alias
ConnectionError = AswanConnectionError

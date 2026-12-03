"""Fake dlt module. It records what the pipeline file declares and runs nothing."""

DATASETS = []      # (kind, name, comment, function name)
EXPECTATIONS = []  # (function name, action, {rule name: sql})
FLOWS = []         # keyword arguments of each create_auto_cdc_flow call
_pending = []


def reset():
    DATASETS.clear()
    EXPECTATIONS.clear()
    FLOWS.clear()
    _pending.clear()


def _dataset(kind):
    def factory(**kwargs):
        def decorate(fn):
            DATASETS.append((kind, kwargs.get("name"), kwargs.get("comment"), fn.__name__))
            for action, rules in _pending:
                EXPECTATIONS.append((fn.__name__, action, dict(rules)))
            _pending.clear()
            return fn
        return decorate
    return factory


def _expect(action):
    def factory(rules):
        def decorate(fn):
            # Decorators apply bottom-up, so they run before table or view.
            _pending.append((action, rules))
            return fn
        return decorate
    return factory


table = _dataset("table")
view = _dataset("view")
expect_all = _expect("warn")
expect_all_or_drop = _expect("drop")
expect_all_or_fail = _expect("fail")


def create_streaming_table(**kwargs):
    DATASETS.append(("streaming_table", kwargs.get("name"), kwargs.get("comment"), None))


def create_auto_cdc_flow(**kwargs):
    FLOWS.append(kwargs)


def read(name):
    raise AssertionError("the stub does not run dataset functions")


read_stream = read

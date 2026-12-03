"""Fake pyspark.sql. Every attribute and call returns a permissive placeholder."""
import sys
import types


class Any:
    def __getattr__(self, name):
        return Any()

    def __call__(self, *args, **kwargs):
        return Any()


class _Module(types.ModuleType):
    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return Any()


Window = Any()
functions = _Module("pyspark.sql.functions")
types_mod = _Module("pyspark.sql.types")
sys.modules["pyspark.sql.functions"] = functions
sys.modules["pyspark.sql.types"] = types_mod
# "from pyspark.sql import types" finds the attribute named types.
globals()["types"] = types_mod
